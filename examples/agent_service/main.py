# -*- coding: utf-8 -*-
"""启动智能体服务（Agent Service）的示例脚本。

整体流程分三个阶段：
1. 导入期（本文件模块级代码）：构造存储/消息总线/向量库等组件对象，
   调用 create_app(...) 组装出 FastAPI 应用（此时尚未真正连接 Redis）。
2. lifespan 启动期（app/_lifespan.py）：uvicorn 拉起应用后，按序连接
   各资源、组装服务层、启动队列消费协程（WakeupDispatcher 等）。
3. 就绪服务期：监听 8000 端口，由 HTTP 请求 / SSE / 定时任务 / 渠道消息驱动。
"""
import os
import sys

import uvicorn
from fastapi.middleware import Middleware
from fastapi.middleware.cors import CORSMiddleware

from agentscope.app import create_app, SubAgentTemplate
from agentscope.app.channel import (
    DingTalkChannel,
    DiscordChannel,
    FeishuChannel,
)
from agentscope.app.hub import ClawSkillHub, GitHubMCPHub
from agentscope.app.message_bus import InMemoryMessageBus
from agentscope.app.rag.knowledge_base_manager import CollectionPerKbManager
from agentscope.app.storage import RedisStorage
from agentscope.app.workspace_manager import LocalWorkspaceManager
from agentscope.mcp import MCPClient, StdioMCPConfig, HttpMCPConfig
from agentscope.middleware import AgenticMemoryMiddleware, MiddlewareBase
from agentscope.permission import PermissionContext, PermissionMode
from agentscope.rag import ApproxTokenChunker, QdrantStore
from agentscope.workspace import WorkspaceBase

# ---------------------------------------------------------------------------
# 默认 MCP 工具服务器：每个新建的工作区都会自动挂载这些 MCP。
# playwright 提供浏览器操作能力（打开网页/点击/填表/截图等）。
# StdioMCPConfig 表示以子进程方式启动 MCP（npx 拉取并运行官方包）；
# is_stateful=True 表示该 MCP 有会话状态（浏览器实例），需保持长连接。
# ---------------------------------------------------------------------------
default_mcps = [
    MCPClient(
        name="playwright",
        mcp_config=StdioMCPConfig(
            command="npx",
            args=["@playwright/mcp@latest"],
        ),
        is_stateful=True,
    ),
]

# 可选：设置了 AMAP_API_KEY 环境变量时，追加高德地图 MCP（地点搜索/路线规划）。
# HttpMCPConfig 表示连接远程 HTTP MCP 服务，无需本地子进程；
# is_stateful=False 表示无状态，每次调用独立。
if os.getenv("AMAP_API_KEY"):
    default_mcps.append(
        MCPClient(
            name="amap",
            mcp_config=HttpMCPConfig(
                url=f"https://mcp.amap.com/mcp?key="
                f"{os.environ['AMAP_API_KEY']}",
            ),
            is_stateful=False,
        ),
    )

# ---------------------------------------------------------------------------
# 持久化存储：所有用户数据（agent 配置/凭据/会话消息/知识库元数据）都存 Redis。
# 键格式为 agentscope:user:{user_id}:agent:{agent_id} 等，按用户隔离。
# 注意：这里只是构造对象，真正建立连接发生在 lifespan 启动阶段。
# ---------------------------------------------------------------------------
storage = RedisStorage(
    host="localhost",
    port=6379,
)

# 向量库：知识库文档的 embedding 向量存这里。
# ⚠ ":memory:" 是进程内存模式——后端重启后所有向量丢失（Redis 里的
# 知识库元数据还在，但检索会失效）。生产环境应改为持久化 Qdrant 实例。
vector_store = QdrantStore(location=":memory:")


async def longterm_memory_factory(
    user_id: str,
    agent_id: str,
    session_id: str,
    workspace: WorkspaceBase,
) -> list[MiddlewareBase]:
    """为每次 agent 组装挂载"Markdown 文件长期记忆"中间件。

    这是一个中间件工厂函数：每轮对话组装 agent 时被调用一次，
    返回要附加到该 agent 的中间件列表（可按 user/agent/session 定制）。

    AgenticMemoryMiddleware 会在工作区维护 MEMORY.md 等记忆文件，
    让 agent 跨会话记住重要信息。记忆文件存在会话工作区目录下，
    因此无论工作区绑定的是本地还是沙箱后端都能访问。
    """
    # 本示例不按用户/会话区分，统一挂同样的记忆中间件
    del user_id, agent_id, session_id
    return [
        AgenticMemoryMiddleware(
            workdir=workspace.workdir,
            backend=workspace.get_backend(),
        ),
    ]


# ---------------------------------------------------------------------------
# 组装 FastAPI 应用：create_app 是框架的总装配入口。
# 它把所有组件挂到 app.state、注册全部内置路由（/chat /agent /credential
# /sessions /knowledge_bases 等），并绑定 lifespan 生命周期管理。
# ---------------------------------------------------------------------------
app = create_app(
    storage=storage,
    # 消息总线：负责聊天触发排队、会话锁、事件推送（SSE 的数据来源）。
    # InMemoryMessageBus 仅适用于单进程部署。
    message_bus=InMemoryMessageBus(),
    # -- 多进程/生产部署建议改用 Redis 消息总线（与存储可共用同一 Redis）：
    # -- 取消下面的注释并替换上面的 InMemoryMessageBus()：
    #
    # from agentscope.app.message_bus import RedisMessageBus
    # message_bus=RedisMessageBus(
    #     host="localhost",
    #     port=6379,
    # ),
    # 工作区管理器：为每个 agent/会话提供独立的文件目录与工具执行环境。
    # LocalWorkspaceManager 直接在本机文件系统上建目录（无沙箱隔离）；
    # 生产可换 Docker/E2B/K8s 等沙箱后端。
    workspace_manager=LocalWorkspaceManager(
        # 工作区根目录：examples/agent_service/workspaces/
        basedir=os.path.join(
            os.path.dirname(os.path.abspath(__file__)),
            "workspaces",
        ),
        # 每个新工作区自动挂载的默认 MCP（上面定义的 playwright 等）
        default_mcps=default_mcps,
    ),
    # 知识库功能：基于内存 Qdrant 向量库。
    # CollectionPerKbManager 为每个知识库单独建一个 collection，
    # 因此不同知识库可以用不同维度的 embedding 模型。
    knowledge_base_manager=CollectionPerKbManager(
        storage=storage,
        vector_store=vector_store,
    ),
    # 创建知识库时可选的分块器（chunker）类型；
    # 选定的类型和参数会固定在该知识库上。ApproxTokenChunker 按近似 token 数切块。
    knowledge_chunkers=[ApproxTokenChunker],
    # 资源市场（UI 的 /hub 页面浏览）：MCP 市场 + 技能市场。
    # 市场本身不需要凭据——每张 MCP 卡片在自己的 inputs_schema 里
    # 声明需要用户填什么 key。ClawHub token 只用于提升限流额度。
    mcp_hubs=[GitHubMCPHub()],
    skill_hubs=[ClawSkillHub(api_token=os.getenv("CLAWHUB_API_TOKEN"))],
    # 自定义子代理模板：leader agent 建团队时可生成这种类型的成员。
    # 这是"能力型编码"的典型例子——模板逻辑写死在代码里，UI 用户只能选用。
    custom_subagent_templates=[
        SubAgentTemplate(
            type="explorer",
            description=(
                "Read-only agents specialized in exploration tasks. It can "
                "read files but cannot modify, create, or delete them. Use "
                "this agent type when you need to investigate the codebase, "
                "understand its structure, or gather information from files "
                "to support planning—without making any changes."
            ),
            # 成员的系统提示词模板：{member_name}/{team_name} 等占位符
            # 在组队时由框架填充。注意保持英文——这是发给 LLM 的提示词。
            system_prompt_template="""You are {member_name}, an explorer \
agent in team '{team_name}' led by {leader_name}.

Team purpose: {team_description}

Your role: {member_description}

## Responsibilities
- Complete the exploration tasks assigned by the team leader.
- You are read-only: you may inspect files and the codebase, but you must \
never modify, create, or delete anything.

## Reporting
- Always report the task result back to {leader_name} using the TeamSay \
tool, whether the task succeeds or fails.
- Keep your private reasoning private; only share conclusions and findings \
that the leader needs.

Note: `TeamSay` is your ONLY channel to communicate with {leader_name} and \
the other team members. Any other output you produce is invisible to them, \
so anything you want them to see MUST be sent through `TeamSay`.""",
            permission_context=PermissionContext(
                # 只读权限模式：工具层强制禁止写/删操作（不是仅靠提示词约束）
                mode=PermissionMode.EXPLORE,
            ),
        ),
    ],
    # 长期记忆中间件工厂（上面定义的函数）。
    # 默认工作区按 agent 隔离（PER_AGENT），因此同一 agent 的记忆跨会话保留。
    extra_agent_middlewares=longterm_memory_factory,
    # FastAPI HTTP 层中间件（区别于上面的 agent 中间件）：
    # CORS 全放开，允许 Web UI（5173 端口）跨域调用本服务（8000 端口）。
    # 生产环境应收紧 allow_origins，并可在此追加 JWT 鉴权中间件。
    extra_middlewares=[
        Middleware(
            CORSMiddleware,
            allow_origins=["*"],
            allow_methods=["*"],
            allow_headers=["*"],
        ),
    ],
    # IM 渠道：注册后 UI 里可配置钉钉/Discord/飞书机器人，
    # 让 agent 直接在群聊/私聊里收发消息（渠道消息也会触发聊天运行）。
    channels=[
        DingTalkChannel,
        DiscordChannel,
        FeishuChannel,
    ],
)


if __name__ == "__main__":
    # 启动服务：uvicorn 加载本模块的 app 对象并监听 8000 端口。
    # 启动后 lifespan 自动连接 Redis、启动调度器与队列消费协程。
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        # Windows 下必须关闭热重载：热重载强制使用 SelectorEventLoop，
        # 该事件循环无法创建子进程，会导致 Bash/PowerShell 等内置工具失效。
        reload=sys.platform != "win32",
    )
