# -*- coding: utf-8 -*-
"""Session router — create, list, update, delete, stream, and get messages.

会话路由 —— 创建、列表、更新、删除、SSE 事件流订阅与历史消息查询。
"""
import asyncio
import inspect
import json
from collections import OrderedDict
from typing import AsyncGenerator, Awaitable, Callable
from uuid import uuid4

from fastapi import APIRouter, Depends, HTTPException, Query, status
from fastapi.responses import StreamingResponse
from pydantic import ValidationError

from ..._utils._common import _generate_id
from ..access import ResourceKind
from ..deps import (
    get_chat_service,
    get_current_user_id,
    get_message_bus,
    get_resource_access_service,
    get_session_service,
    get_storage,
    get_workspace_manager,
)
from ._schema import (
    CreateSessionRequest,
    CreateSessionResponse,
    InterruptSessionResponse,
    ListMessagesResponse,
    ListSessionsResponse,
    SessionStatusResponse,
    SessionView,
    TeamDetailResponse,
    TeamMemberView,
    UpdateSessionRequest,
)
from ..message_bus import MessageBus, MessageBusKeys
from ..message_bus._base import (
    RegisterSubscriptionBarrier,
    session_event_payload,
)
from .._service import (
    AgentView,
    ResourceAccessService,
    ChatService,
    SessionService,
    SessionStatus,
    SessionProjection,
    SubagentHitlProjector,
    validate_tts_model_config,
)
from ..storage import (
    ASRModelConfig,
    PipelineVoiceConfig,
    ChatModelConfig,
    RealtimeModelConfig,
    SessionKnowledgeConfig,
    TTSModelConfig,
    SessionConfig,
    SessionNaming,
    SessionRecord,
    StorageBase,
    TeamRecord,
)
from ...message import ToolCallState
from ..storage._utils import _ensure_team_members, _resolve_team_leader
from ...event import CustomEvent
from ..workspace_manager import WorkspaceManagerBase


async def _validate_pipeline_voice(
    config: PipelineVoiceConfig | None,
    user_id: str,
    access: ResourceAccessService,
    storage: StorageBase,
) -> None:
    """Validate independent voice credentials without enabling chat TTS.

    校验独立的语音凭证，但不启用聊天 TTS。
    """
    if config is not None:
        await _ensure_credential_exists(
            access,
            user_id,
            config.chat_model_config,
        )
        await _ensure_credential_exists(
            access,
            user_id,
            config.asr_model_config,
        )
        await validate_tts_model_config(
            user_id,
            config.tts_model_config,
            access,
            storage,
        )


async def _build_team_detail(
    storage: StorageBase,
    access: ResourceAccessService,
    user_id: str,
    team: TeamRecord,
) -> TeamDetailResponse:
    """Resolve a team's leader agent + member agents into a
    :class:`TeamDetailResponse` for the session list endpoint.

    把团队的 leader agent 与成员 agent 解析成
    :class:`TeamDetailResponse`，供会话列表端点使用。

    Args:
        storage (`StorageBase`):
            Application storage. Used to look up the leader session,
            each member agent, and each member's session.
            应用存储。用于查找 leader 会话、各成员 agent 及其会话。
        access (`ResourceAccessService`):
            Resolves roster agents against the viewer's current grants.
            按查看者当前授权解析名册中的 agent。
        user_id (`str`):
            The owner user id.
            归属用户 id。
        team (`TeamRecord`):
            The team to resolve. Caller has already loaded it.
            待解析的团队。调用方已加载完毕。

    Returns:
        `TeamDetailResponse`:
            The team plus its resolved leader and member agents (each
            member paired with its session id when available).
            团队及其解析后的 leader 与成员 agent（每个成员在可用时
            附带其会话 id）。
    """
    leader_agent: AgentView | None = None
    leader = await _resolve_team_leader(storage, user_id, team)
    if leader is not None:
        leader_agent = AgentView.model_validate(
            {
                **leader.agent.model_dump(),
                "editable": leader.agent.user_id == user_id,
            },
        )

    members: list[TeamMemberView] = []
    for member in await _ensure_team_members(storage, user_id, team):
        agent = await access.try_resolve_agent(user_id, member.agent_id)
        if agent is None or agent.user_id != member.owner_id:
            continue
        # Use the member's team-scoped session id directly; an invited
        # agent has multiple sessions and only ``member.session_id``
        # belongs to this team. A member whose owner is not the current
        # user was invited from another user's pool — read-only here.
        # 直接使用成员的团队作用域会话 id；受邀 agent 有多个会话，
        # 只有 ``member.session_id`` 属于本团队。归属者不是当前用户
        # 的成员是从其他用户的池子里受邀来的——此处只读。
        members.append(
            TeamMemberView(
                agent=AgentView.model_validate(
                    {
                        **agent.model_dump(),
                        "editable": member.owner_id == user_id,
                    },
                ),
                session_id=member.session_id,
            ),
        )

    return TeamDetailResponse(
        team=team,
        leader_agent=leader_agent,
        members=members,
    )


session_router = APIRouter(
    prefix="/sessions",
    tags=["sessions"],
    responses={404: {"description": "Not found"}},
)


async def _ensure_credential_exists(
    access: ResourceAccessService,
    user_id: str,
    config: (
        ASRModelConfig
        | ChatModelConfig
        | RealtimeModelConfig
        | TTSModelConfig
        | None
    ),
) -> None:
    """Validate that the credential referenced by ``config`` is visible to
    the given user (own or shared). No-op when ``config`` is ``None``.

    校验 ``config`` 引用的凭证对该用户可见（自有或被共享）。
    ``config`` 为 ``None`` 时不做任何事。

    Args:
        access (`ResourceAccessService`): Injected access service.
            注入的访问服务。
        user_id (`str`): The authenticated user ID.
            已认证用户 ID。
        config (`ASRModelConfig | ChatModelConfig | RealtimeModelConfig | \
            TTSModelConfig | None`): Model config to validate. Pass ``None`` \
            to skip the check.
            待校验的模型配置。传 ``None`` 跳过检查。

    Raises:
        `HTTPException`: 404 if the credential does not exist or is not
            visible to the user.
            凭证不存在或对该用户不可见时返回 404。
    """
    if config is None:
        return
    # ``get_resource`` raises 404 when the credential is neither owned
    # nor shared to the viewer — exactly the semantics we want.
    # 凭证既非查看者自有、也未共享给查看者时，``get_resource`` 会抛
    # 404——正是我们想要的语义。
    await access.get_resource(
        user_id,
        ResourceKind.CREDENTIAL,
        config.credential_id,
    )


async def _ensure_knowledge_bases_exist(
    access: ResourceAccessService,
    user_id: str,
    config: SessionKnowledgeConfig | None,
) -> None:
    """Validate every KB id in ``config`` is visible to the given user.

    校验 ``config`` 中每个知识库 id 对该用户可见。

    No-op when ``config`` is ``None`` or its ``knowledge_base_ids``
    list is empty.

    ``config`` 为 ``None`` 或其 ``knowledge_base_ids`` 列表为空时
    不做任何事。

    Args:
        access (`ResourceAccessService`): Injected access service.
            注入的访问服务。
        user_id (`str`): The authenticated user ID.
            已认证用户 ID。
        config (`SessionKnowledgeConfig | None`):
            Knowledge config to validate.  Pass ``None`` to skip.
            待校验的知识库配置。传 ``None`` 跳过。

    Raises:
        `HTTPException`: 404 if any KB id is not visible to the user.
            任一知识库 id 对用户不可见时返回 404。
    """
    if config is None or not config.knowledge_base_ids:
        return
    for kb_id in config.knowledge_base_ids:
        await access.get_resource(
            user_id,
            ResourceKind.KNOWLEDGE_BASE,
            kb_id,
        )


async def _validate_session_config(
    body: CreateSessionRequest | UpdateSessionRequest,
    user_id: str,
    access: ResourceAccessService,
    storage: StorageBase,
) -> None:
    """Validate the model and knowledge base references in a request.

    校验请求中引用的模型与知识库。
    """
    await _ensure_credential_exists(access, user_id, body.chat_model_config)
    await _ensure_credential_exists(
        access,
        user_id,
        body.fallback_chat_model_config,
    )
    await validate_tts_model_config(
        user_id,
        body.tts_model_config,
        access,
        storage,
    )
    await _ensure_credential_exists(access, user_id, body.asr_model_config)
    await _validate_pipeline_voice(
        body.pipeline_voice_config,
        user_id,
        access,
        storage,
    )
    await _ensure_credential_exists(
        access,
        user_id,
        body.realtime_model_config,
    )
    await _ensure_knowledge_bases_exist(
        access,
        user_id,
        body.knowledge_config,
    )


@session_router.get(
    "/",
    response_model=ListSessionsResponse,
    summary="List sessions for an agent",
)
async def list_sessions(
    agent_id: str = Query(description="Filter sessions by agent ID."),
    user_id: str = Depends(get_current_user_id),
    storage: StorageBase = Depends(get_storage),
    access: ResourceAccessService = Depends(get_resource_access_service),
    message_bus: MessageBus = Depends(get_message_bus),
    limit: int | None = Query(default=None, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
) -> ListSessionsResponse:
    """Return all sessions for an agent as enriched
    :class:`SessionView` entries.

    以增强版 :class:`SessionView` 条目返回某 agent 的全部会话。

    Each entry bundles what the chat UI needs to render without
    follow-up requests: the session record, its status, and — when
    the session participates in a team — the resolved team detail
    (leader agent + member agents with their session ids).

    每个条目打包了聊天 UI 渲染所需的一切，无需追加请求：会话记录、
    状态，以及——当会话参与团队时——解析后的团队详情（leader agent
    + 成员 agent 及各自会话 id）。

    The record arrives trimmed: ``state.context``, ``state.summary``
    and ``state.tool_context`` are cleared, since they hold the model's
    conversation and every file it has read. Fetch a session's messages
    from ``GET /sessions/{id}/messages`` instead.

    返回的记录是裁剪过的：``state.context``、``state.summary``、
    ``state.tool_context`` 已清空——它们装着模型对话及其读过的所有
    文件。会话消息请改从 ``GET /sessions/{id}/messages`` 获取。

    Args:
        agent_id (`str`):
            Agent whose sessions to list. May be an agent shared to
            the viewer through :class:`ResourceAccessPolicyBase`;
            the returned sessions are still the viewer's own.
            要列出会话的 agent。可以是通过
            :class:`ResourceAccessPolicyBase` 共享给查看者的 agent；
            返回的会话仍只是查看者自己的。
        user_id (`str`):
            Injected authenticated user ID.
            注入的已认证用户 ID。
        storage (`StorageBase`):
            Injected storage backend.
            注入的存储后端。
        access (`ResourceAccessService`):
            Injected resource access service; used to validate that
            the target agent is visible to the viewer.
            注入的资源访问服务；用于校验目标 agent 对查看者可见。
        message_bus (`MessageBus`):
            Injected message bus (used for ``session_is_running``).
            注入的消息总线（用于 ``session_is_running``）。
        limit (`int | None`):
            Maximum number of sessions; omitted for the legacy full list.
            会话数量上限；省略则沿用旧版全量列表。
        offset (`int`):
            Number of sessions to skip in newest-first order.
            按最新优先排序时跳过的会话数。

    Returns:
        `ListSessionsResponse`:
            Enriched session views and their count.
            增强版会话视图及其数量。

    Raises:
        `HTTPException`: 404 if the agent is not visible to the caller.
            agent 对调用者不可见时返回 404。
    """
    # Verify visibility (own or shared) — raises 404 otherwise. Sessions
    # themselves are always looked up under ``user_id``, so a viewer
    # only ever sees their own runs of a shared agent.
    # 校验可见性（自有或共享）——否则抛 404。会话本身始终按
    # ``user_id`` 查询，因此查看者只会看到自己在共享 agent 上的运行。
    await access.resolve_agent(user_id, agent_id)

    sessions, total = await storage.list_sessions_page(
        user_id,
        agent_id,
        limit=limit,
        offset=offset,
    )
    views: list[SessionView] = []
    for item in sessions:
        session = item.session
        team_detail = None
        if session.team_id:
            team_record = await storage.get_team(user_id, session.team_id)
            if team_record is not None:
                team_detail = await _build_team_detail(
                    storage,
                    access,
                    user_id,
                    team_record,
                )
        is_running = await message_bus.is_locked(
            MessageBusKeys.session_lock(session.id),
        )
        # The live lease overrides the persisted tail tool-call states.
        session_status = (
            SessionStatus.RUNNING
            if is_running
            else SessionService.derive_tool_call_status(item.tool_call_states)
        )
        views.append(
            SessionView(
                session=session,
                is_running=is_running,
                status=session_status,
                team=team_detail,
            ),
        )
    return ListSessionsResponse(sessions=views, total=total)


@session_router.post(
    "/",
    response_model=CreateSessionResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Create a new session",
)
async def create_session(
    body: CreateSessionRequest,
    user_id: str = Depends(get_current_user_id),
    storage: StorageBase = Depends(get_storage),
    workspace_manager: WorkspaceManagerBase = Depends(get_workspace_manager),
    access: ResourceAccessService = Depends(get_resource_access_service),
) -> CreateSessionResponse:
    """Create (or resume) a session for a given agent and workspace.

    为指定 agent 与工作区创建（或续用）会话。

    At most one session exists per ``(user_id, agent_id, workspace_id)``
    triple — a second call with the same triple updates the existing session
    rather than creating a duplicate.

    每个 ``(user_id, agent_id, workspace_id)`` 三元组至多存在一个
    会话——用相同三元组再次调用会更新既有会话，而不是创建重复。

    Args:
        body (`CreateSessionRequest`): Agent, workspace, and model config.
            agent、工作区与模型配置。
        user_id (`str`): Injected authenticated user ID.
            注入的已认证用户 ID。
        storage (`StorageBase`): Injected storage backend.
            注入的存储后端。
        workspace_manager (`WorkspaceManagerBase`): Injected workspace
            manager; consulted via
            :meth:`WorkspaceManagerBase.assign_workspace_id` to fill in
            ``workspace_id`` when the request body omits it.
            注入的工作区管理器；请求体未带 ``workspace_id`` 时，通过
            :meth:`WorkspaceManagerBase.assign_workspace_id` 补齐。
        access (`ResourceAccessService`): Injected access service.
            注入的访问服务。

    Returns:
        `CreateSessionResponse`: The session identifier.
            会话标识。

    Raises:
        `HTTPException`: 404 if the agent / credential / knowledge base
            is not visible to the caller.
            agent / 凭证 / 知识库对调用者不可见时返回 404。
    """
    # Agent must be visible to the caller (own or shared).
    # agent 必须对调用者可见（自有或共享）。
    await access.resolve_agent(user_id, body.agent_id)

    await _validate_session_config(body, user_id, access, storage)

    # Resolve the workspace binding for this session. Explicit
    # ``body.workspace_id`` always wins (used by team invite / borrow
    # flows to force sharing); otherwise defer to the manager's
    # isolation policy — see ``WorkspaceManagerBase.assign_workspace_id``.
    # 解析本会话的工作区绑定。显式的 ``body.workspace_id`` 永远优先
    # （团队邀请/借用流程用它强制共享）；否则交给管理器的隔离策略
    # ——见 ``WorkspaceManagerBase.assign_workspace_id``。
    resolved_workspace_id = body.workspace_id or (
        await workspace_manager.assign_workspace_id(
            user_id=user_id,
            agent_id=body.agent_id,
            session_id=_generate_id(),
        )
    )

    session_record = await storage.upsert_session(
        user_id=user_id,
        agent_id=body.agent_id,
        config=SessionConfig(
            workspace_id=resolved_workspace_id,
            chat_model_config=body.chat_model_config,
            fallback_chat_model_config=body.fallback_chat_model_config,
            tts_model_config=body.tts_model_config,
            pipeline_voice_config=body.pipeline_voice_config,
            asr_model_config=body.asr_model_config,
            realtime_model_config=body.realtime_model_config,
            knowledge_config=body.knowledge_config,
            # A caller that named the session owns that name; anything
            # else starts on the creation timestamp and is the server's
            # to replace once the conversation says what it is about.
            # 调用方给会话起了名，名字就归调用方所有；否则先用创建
            # 时间戳当名字，等对话内容表明主题后由服务端替换。
            naming=SessionNaming(auto=body.name is None),
            **({"name": body.name} if body.name is not None else {}),
        ),
    )
    return CreateSessionResponse(session_id=session_record.id)


@session_router.delete(
    "/{session_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Delete a session",
)
async def delete_session(
    session_id: str,
    agent_id: str = Query(description="Agent the session belongs to."),
    user_id: str = Depends(get_current_user_id),
    session_service: SessionService = Depends(get_session_service),
) -> None:
    """Permanently delete a session and all its associated state.

    永久删除会话及其全部关联状态。

    Cancels any in-flight chat run for this session (and for every
    worker session if this one is a team leader) before dropping
    storage records and bus state. The cancel path is cross-process:
    whichever worker is actually running the session will receive the
    cancel broadcast and abort.

    先取消本会话所有进行中的聊天运行（若本会话是团队 leader，
    还包括每个 worker 会话），再删除存储记录与总线状态。取消路径
    是跨进程的：真正运行该会话的 worker 会收到取消广播并中止。

    Args:
        session_id (`str`): The session to delete.
            要删除的会话。
        agent_id (`str`): The agent the session belongs to.
            会话所属的 agent。
        user_id (`str`): Injected authenticated user ID.
            注入的已认证用户 ID。
        session_service (`SessionService`): Injected session service.
            注入的会话服务。

    Raises:
        `HTTPException`: 404 if the session does not exist or does not belong
            to the authenticated user.
            会话不存在或不属于已认证用户时返回 404。
    """
    deleted = await session_service.delete_session(
        user_id,
        agent_id,
        session_id,
    )
    if not deleted:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Session '{session_id}' not found.",
        )


@session_router.get("/{session_id}/inputs/{message_id}/result")
async def get_input_result(
    session_id: str,
    message_id: str,
    agent_id: str = Query(description="Agent the session belongs to."),
    submission_id: str | None = Query(None, min_length=1),
    user_id: str = Depends(get_current_user_id),
    chat_service: ChatService = Depends(get_chat_service),
) -> dict:
    """Resolve a submitted input using durable execution receipts.

    借助持久化执行回执，解析某次已提交输入的下落。
    """
    try:
        return await chat_service.input_result(
            user_id,
            session_id,
            agent_id,
            message_id,
            submission_id=submission_id,
        )
    except LookupError as exc:
        raise HTTPException(
            status_code=404,
            detail={"code": "session_not_found", "message": str(exc)},
        ) from exc


@session_router.post(
    "/{session_id}/interrupt",
    status_code=status.HTTP_202_ACCEPTED,
    summary="Interrupt a running or HITL-parked chat run for a session",
    responses={
        404: {"description": "Session not found."},
    },
)
async def interrupt_session(
    session_id: str,
    agent_id: str = Query(description="Agent the session belongs to."),
    reply_id: str
    | None = Query(
        None,
        min_length=1,
        description="Only interrupt this reply; ignore a stale target.",
    ),
    user_id: str = Depends(get_current_user_id),
    chat_service: ChatService = Depends(get_chat_service),
) -> InterruptSessionResponse:
    """Request interruption of an in-progress reply for a session.

    请求中断某会话正在进行的回复。

    Thin HTTP wrapper around :meth:`ChatService.interrupt`; see that
    method for the running vs not-running dispatch. Idempotent — an
    idle target session is a silent no-op at the agent layer.

    只是 :meth:`ChatService.interrupt` 的薄 HTTP 包装；运行中/未运行
    的分派逻辑见该方法。幂等——目标会话空闲时在 agent 层静默无操作。

    Args:
        session_id: The session whose reply should be interrupted.
            要中断其回复的会话。
        agent_id: The agent that owns the session.
            拥有该会话的 agent。
        reply_id: Optional target reply; later replies must remain untouched.
            可选的目标回复；更晚的回复必须不受影响。
        user_id: Injected authenticated user id.
            注入的已认证用户 id。
        chat_service: Injected chat service.
            注入的聊天服务。

    Returns:
        202 with :class:`InterruptSessionResponse` echoing the
        session id.
        返回 202 及 :class:`InterruptSessionResponse`（回显会话 id）。

    Raises:
        HTTPException: 404 if the session does not exist.
            会话不存在时返回 404。
    """
    try:
        await chat_service.interrupt(
            user_id,
            session_id,
            agent_id,
            reply_id=reply_id,
        )
    except LookupError as e:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(e),
        ) from e
    return InterruptSessionResponse(session_id=session_id)


@session_router.patch(
    "/{session_id}",
    response_model=SessionRecord,
    summary="Update a session",
)
async def update_session(
    session_id: str,
    body: UpdateSessionRequest,
    agent_id: str = Query(description="Agent the session belongs to."),
    user_id: str = Depends(get_current_user_id),
    storage: StorageBase = Depends(get_storage),
    access: ResourceAccessService = Depends(get_resource_access_service),
    message_bus: MessageBus = Depends(get_message_bus),
) -> SessionRecord:
    """Update the configuration of an existing session.

    更新已有会话的配置（PATCH，局部更新）。

    Rejected while a chat run holds the session: the agent snapshots
    its configuration once at run start, so a mid-run change would be
    ignored for the current reply anyway — and writing it would race
    the run's own state persistence.

    会话正被某次 chat 运行持有时会被拒绝：agent 只在运行开始时对配置
    做一次快照，运行中途改配置对当前这轮回复本来就不生效——而且写入
    还会与运行自身的状态持久化产生竞态。

    Args:
        session_id (`str`): The session to update.
            要更新的会话。
        body (`UpdateSessionRequest`): Fields to update.
            要更新的字段。
        user_id (`str`): Injected authenticated user ID.
            注入的已认证用户 ID。
        storage (`StorageBase`): Injected storage backend.
            注入的存储后端。
        access (`ResourceAccessService`): Injected access service.
            注入的访问权限服务。
        message_bus (`MessageBus`): Injected message bus; used to
            detect an in-flight run.
            注入的消息总线；用于探测是否有运行正在进行。

    Returns:
        `SessionRecord`: The full session record after the update.
        更新后的完整会话记录。

    Raises:
        `HTTPException`: 404 if the session does not exist, or if the
            referenced credential / KB is not visible to the caller;
            409 if a chat run is currently active on the session.
            会话不存在、或引用的凭证/知识库对调用者不可见时返回 404；
            会话上正有 chat 运行时返回 409。
    """
    # 先拿"配置锁"再读改写，防止两个并发 PATCH 互相覆盖
    # （≈ Java 里对同一行记录先加分布式锁再做 read-modify-write）。
    async with message_bus.acquire_lock(
        MessageBusKeys.session_config_lock(session_id),
    ):
        return await _patch_session_config(
            session_id,
            body,
            agent_id,
            user_id,
            storage,
            access,
            message_bus,
        )


async def _patch_session_config(
    session_id: str,
    body: UpdateSessionRequest,
    agent_id: str,
    user_id: str,
    storage: StorageBase,
    access: ResourceAccessService,
    message_bus: MessageBus,
) -> SessionRecord:
    """Merge a PATCH into the latest record under the config lock.

    在配置锁保护下，把 PATCH 合并进最新的会话记录。
    """
    existing = await storage.get_session(user_id, agent_id, session_id)
    if existing is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Session '{session_id}' not found.",
        )

    # Checked after the 404 so a missing session reports as missing, and
    # before the validation round trips below so we fail fast.
    # 放在 404 之后检查：会话不存在就报"不存在"；放在下面的校验往返
    # 之前检查：正在运行就尽早失败（fail fast），省掉无谓的校验开销。
    if await message_bus.is_locked(MessageBusKeys.session_lock(session_id)):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=(
                "Cannot modify session configuration while the session "
                "is running."
            ),
        )

    await _validate_session_config(body, user_id, access, storage)

    # ``None`` leaves the stored state untouched (see
    # ``StorageBase.upsert_session``). ``permission_mode`` is the only
    # request field living inside ``state``; every other field is a
    # pure config write, and rewriting ``state`` for those would put
    # this handler's opening snapshot back over whatever the run has
    # persisted since.
    # state 传 ``None`` 表示不动已存储的运行状态（见
    # ``StorageBase.upsert_session``）。``permission_mode`` 是唯一
    # 存放在 ``state`` 里的请求字段；其余字段都是纯配置写入。若为
    # 那些字段也重写 ``state``，就会用本 handler 开头读的旧快照覆盖
    # 掉运行期间 agent 已持久化的新状态（丢失更新）。
    updated_state = None
    if body.permission_mode is not None:
        updated_ctx = existing.state.permission_context.model_copy(
            update={"mode": body.permission_mode},
        )

        updated_state = existing.state.model_copy(
            update={
                "permission_context": updated_ctx,
            },
        )

    # PATCH semantics: only fields explicitly present in the request body are
    # applied. ``exclude_unset=True`` lets clients distinguish "leave
    # unchanged" (omit) from "clear" (send ``null``) — required for clearing
    # ``fallback_chat_model_config``.
    # PATCH 语义：只应用请求体里显式出现的字段。``exclude_unset=True``
    # 让客户端能区分"保持不变"（不传该字段）和"清空"（显式传 null）——
    # 清空 ``fallback_chat_model_config``（备用模型配置）必须靠这个。
    # ≈ Jackson 里区分"字段缺失"与"字段为 null"的 JsonNullable 方案。
    config_updates = body.model_dump(
        exclude_unset=True,
        exclude={"permission_mode"},
    )
    # 语音配置做浅合并：旧配置打底、请求里显式给的字段覆盖，
    # 没给的字段保留旧值（嵌套对象也是 PATCH 语义）。
    current_voice = existing.config.pipeline_voice_config
    if body.pipeline_voice_config is not None and current_voice is not None:
        config_updates["pipeline_voice_config"] = {
            **current_voice.model_dump(),
            **config_updates["pipeline_voice_config"],
        }

    # An explicit rename settles the name for good — auto-naming must
    # not overwrite what the user just typed.
    # 用户显式改名后名字就此定死——关掉自动命名（naming.auto=False），
    # 不能让自动起名覆盖用户刚敲的名字。
    if "name" in config_updates:
        config_updates["naming"] = {
            **existing.config.naming.model_dump(),
            "auto": False,
        }

    try:
        updated_config = SessionConfig.model_validate(
            {**existing.config.model_dump(mode="json"), **config_updates},
        )
    except ValidationError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=exc.errors(),
        ) from exc

    return await storage.upsert_session(
        user_id=user_id,
        agent_id=agent_id,
        config=updated_config,
        state=updated_state,
        session_id=session_id,
    )


# ----------------------------------------------------------------------
# Messages: fetch persisted messages for a session
# 消息：拉取某会话已持久化的历史消息
# ----------------------------------------------------------------------


@session_router.get(
    "/{session_id}/messages",
    response_model=ListMessagesResponse,
    summary="List messages for a session",
)
async def list_messages(
    session_id: str,
    agent_id: str = Query(description="Agent the session belongs to."),
    before: str
    | None = Query(
        None,
        description=(
            "A message ID used as the pagination cursor. Omit to get "
            "the latest page. Provide a message ID from a previous "
            "response to load older messages."
        ),
    ),
    offset: int
    | None = Query(
        None,
        deprecated=True,
        description=(
            "**Deprecated.** Use ``before`` for cursor-based pagination. "
            "This parameter is always ignored."
        ),
    ),
    limit: int = Query(50, ge=1, le=200, description="Max messages."),
    user_id: str = Depends(get_current_user_id),
    storage: StorageBase = Depends(get_storage),
    message_bus: MessageBus = Depends(get_message_bus),
) -> ListMessagesResponse:
    """Return persisted messages for a session with cursor-based
    pagination.

    返回会话已持久化的消息，采用游标（cursor）分页。

    Args:
        session_id: The session to query.
            要查询的会话。
        agent_id: Agent the session belongs to.
            会话所属的 agent。
        before: A message ID used as the pagination cursor. Omit for
            the latest page; provide a message ID from a previous
            response to load older messages.
            作为分页游标的消息 ID。不传则取最新一页；传上一次响应里
            的消息 ID 可加载更早的消息（向上翻页）。
        offset: **Deprecated.** Numeric offset, always ignored. Still
            accepted for backward compatibility.
            **已废弃。**数字偏移量，永远被忽略；为向后兼容仍接受该参数。
        limit: Maximum number of messages to return.
            返回消息数上限。
        user_id: Injected authenticated user ID.
            注入的已认证用户 ID。
        storage: Injected storage backend.
            注入的存储后端。
        message_bus: Injected message bus.
            注入的消息总线。

    Returns:
        Messages, their replay cursor, running status, and whether more
        pages exist.
        消息列表、SSE 回放游标（event_cursor）、是否正在运行、是否还有
        更多页。前端拿 event_cursor 去连 /stream 做断点续传。
    """
    existing = await storage.get_session(user_id, agent_id, session_id)
    if existing is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Session '{session_id}' not found.",
        )

    # Forward deprecated offset via kwargs so storage can warn.
    # 把废弃的 offset 经 kwargs 透传给存储层，让存储层去打警告。
    extra: dict = {}
    if offset is not None:
        extra["offset"] = offset

    event_cursor = None
    if before is not None or offset is not None:
        # 向上翻旧页：纯历史查询，不需要回放游标。
        messages, has_more = await storage.list_messages(
            user_id,
            session_id,
            limit=limit,
            before=before,
            **extra,
        )
    else:
        # 取最新一页：在 checkpoint 锁保护下，把"读游标 + 读消息"做成
        # 原子快照——防止读到游标后、读消息前，run 恰好收尾做了
        # checkpoint + 裁剪，导致游标和消息对不上（前端断线重连会丢事件）。
        checkpoint_key = MessageBusKeys.session_event_checkpoint(session_id)
        async with message_bus.acquire_lock(
            MessageBusKeys.session_event_checkpoint_lock(session_id),
            ttl_secs=(MessageBusKeys.SESSION_EVENT_CHECKPOINT_LOCK_TTL_SECS),
        ):
            event_cursor = await message_bus.registry_get(
                checkpoint_key,
                MessageBusKeys.SESSION_EVENT_CURSOR_FIELD,
            )
            messages, has_more = await storage.list_messages(
                user_id,
                session_id,
                limit=limit,
                before=before,
                **extra,
            )
    return ListMessagesResponse(
        messages=messages,
        event_cursor=event_cursor,
        is_running=await message_bus.is_locked(
            MessageBusKeys.session_lock(session_id),
        ),
        has_more=has_more,
    )


# ----------------------------------------------------------------------
# Status probe: unified session status (cluster liveness + parking state)
# 状态探针：统一的会话状态（集群存活信号 + HITL 停靠状态）
# ----------------------------------------------------------------------


@session_router.get(
    "/{session_id}/status",
    response_model=SessionStatusResponse,
    summary="Probe the session's high-level status",
)
async def get_session_status(
    session_id: str,
    agent_id: str = Query(description="Agent the session belongs to."),
    user_id: str = Depends(get_current_user_id),
    session_service: SessionService = Depends(get_session_service),
) -> SessionStatusResponse:
    """Return the unified :class:`SessionStatus` for a session.

    返回会话的统一状态 :class:`SessionStatus`（四值枚举）。

    Ownership validation, cluster-liveness probing, and parked-state
    derivation are all delegated to
    :meth:`SessionService.get_session_status` — see that method for
    the precedence rules that collapse the two orthogonal signals
    (message-bus run lock + persisted context tail) into a single
    four-valued enum.

    归属校验、集群存活探测、停靠（HITL 等待确认）状态推导全部委托给
    :meth:`SessionService.get_session_status`——两个正交信号（消息总线
    上的运行锁 + 持久化上下文的尾部消息）如何按优先级折叠成一个四值
    枚举，见该方法的优先级规则。

    Args:
        session_id (`str`):
            The session to probe.
            要探测的会话。
        agent_id (`str`):
            The agent that owns the session (ownership validation).
            拥有该会话的 agent（用于归属校验）。
        user_id (`str`):
            Injected authenticated user ID.
            注入的已认证用户 ID。
        session_service (`SessionService`):
            Injected session service. Owns both storage and message
            bus dependencies so the composed answer is derived in a
            single layer.
            注入的会话服务。它同时持有存储和消息总线两个依赖，
            组合答案在同一层内推导完成。

    Returns:
        `SessionStatusResponse`:
            The probed session id and its unified status.
            被探测的会话 id 及其统一状态。

    Raises:
        `HTTPException`: 404 if the session does not exist or does not
            belong to the authenticated user.
            会话不存在或不属于当前认证用户时返回 404。
    """
    session_status = await session_service.get_session_status(
        user_id,
        agent_id,
        session_id,
    )
    if session_status is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Session '{session_id}' not found.",
        )
    return SessionStatusResponse(
        session_id=session_id,
        status=session_status,
    )


# ----------------------------------------------------------------------
# Stream: live SSE connection for session events
# 流：会话事件的 SSE 实时连接（先回放录像带，再推实时门铃）
# ----------------------------------------------------------------------

_HEARTBEAT_INTERVAL_SECS = 30
_SUBSCRIBE_TIMEOUT_SECS = 5.0
# Interval between SSE heartbeat comment frames (``:\\n\\n``).
# SSE 心跳注释帧（``:\n\n``）的发送间隔；订阅就绪的等待超时为 5 秒。


def _subscribe_session_events(
    bus: MessageBus,
    key: str,
    on_ready: Callable[[], None],
    on_barrier: RegisterSubscriptionBarrier,
) -> AsyncGenerator[dict, None]:
    """Subscribe with an ordered barrier when the backend accepts it.

    后端支持时用"有序屏障"订阅；不支持则退回只带就绪回调的订阅。

    用 inspect.signature().bind 探测 subscribe 是否接受 on_barrier
    参数（≈ Java 里反射探测方法重载是否存在），实现新旧后端的兼容：
    Redis 后端支持 on_barrier（订阅方内置的有序冲刷），旧后端只有
    on_ready，此时由 _LegacySessionBarrier 在应用层自己造屏障。
    """
    subscribe = bus.subscribe
    try:
        inspect.signature(subscribe).bind(
            key,
            on_ready=on_ready,
            on_barrier=on_barrier,
        )
    except (TypeError, ValueError):
        return subscribe(key, on_ready=on_ready)
    return subscribe(key, on_ready=on_ready, on_barrier=on_barrier)


class _SessionBarrierTimeout(TimeoutError):
    """The subscription could not confirm delivery before replay.

    回放前无法确认订阅已能收到投递（屏障超时）。
    """


class _LegacySessionBarrier:
    """Confirm FIFO delivery on a readiness-only session subscription.

    在"只有就绪回调"的旧式订阅上，自行确认 FIFO 投递已打通。

    原理：往同一频道发一个带随机 token 的"标记帧"，因为 Pub/Sub 按
    发布顺序投递，等自己收到这个标记，就证明标记之前发布的所有会话
    事件都已进入本地队列——≈ 消息队列里发一条 ping 消息确认链路连通。
    """

    def __init__(self, bus: MessageBus, key: str) -> None:
        self.bus = bus
        self.key = key
        self.token: str | None = None
        self.received = asyncio.Event()

    async def flush(self) -> None:
        """Receive our own live marker after preceding session events.

        在先前发布的会话事件之后，收到自己发的实时标记。
        """
        self.token = uuid4().hex
        self.received.clear()
        marker = {MessageBusKeys.SESSION_BARRIER_FIELD: self.token}
        for _ in range(3):
            try:
                async with asyncio.timeout(_HEARTBEAT_INTERVAL_SECS):
                    await self.bus.publish(self.key, marker)
                    await self.received.wait()
                return
            except asyncio.TimeoutError:
                # A best-effort broadcast may drop a marker. Retry this
                # flush with the same token so either copy can confirm it.
                # 尽力而为的广播可能丢标记。用同一个 token 重试本次
                # 冲刷，两份标记任意一份到达都能确认。
                continue
        raise _SessionBarrierTimeout

    def consume(self, event: dict) -> bool:
        """Hide all markers and acknowledge only the current local flush.

        拦截（隐藏）所有标记帧不让它们下发给浏览器；只有 token 匹配
        当前这次本地冲刷的标记才置位 received。返回 True 表示该帧是
        标记、已被消费掉。
        """
        if MessageBusKeys.SESSION_BARRIER_FIELD not in event:
            return False
        if event[MessageBusKeys.SESSION_BARRIER_FIELD] == self.token:
            self.received.set()
        return True


class _SessionHistoryGap(Exception):
    """A trim removed events between the delivered and buffered frames.

    裁剪（trim）把"已投递帧"和"缓冲帧"之间的事件删掉了——历史出现
    无法弥合的缺口，只能让客户端带新游标重连。
    """


class _SessionEventReplay:
    """Merge the append-ordered log and live events using opaque cursors.

    用不透明游标把"按追加顺序排列的日志（Stream 录像带）"和"实时
    事件（Pub/Sub 门铃）"合并成一条不重、不漏、有序的事件流。

    核心字段：
    - cursor：已投递给客户端的最后一个 entry id（断点游标）；
    - pending：从录像带补读出来、尚未投递的缓冲帧（有序字典）；
    - unverified：补读到的、但无法证明与已投递部分连续衔接的帧
      （可能被裁剪掐断了前缀）；
    - recent：最近投递过的 id 集合，用于去重迟到的实时通知；
    - queued：已进入本地 feeder 队列的实时帧 id 集合。
    """

    def __init__(self, bus: MessageBus, key: str, after: str | None) -> None:
        self.bus = bus
        self.key = key
        self.cursor = after
        self.validated_session: str | None = None
        self.pending: OrderedDict[str, dict] = OrderedDict()
        self.unverified: set[str] = set()
        self.recent: OrderedDict[str, None] = OrderedDict()
        self.queued: set[str] = set()

    async def read(self) -> list[tuple[str, dict]]:
        """Extend the buffered log after its tail or the delivered cursor.

        从缓冲尾部（没有缓冲则从已投递游标）之后继续补读录像带。
        """
        anchor = next(reversed(self.pending), self.cursor)
        rows = await self.bus.log_read(
            self.key,
            since=anchor,
            max_count=MessageBusKeys.SESSION_REPLAY_MAX_LEN,
        )
        self.pending.update(rows)
        if rows and self.validated_session is not None:
            # A heartbeat can see the trimmed suffix before its notification
            # (and thus before seeing the notification's predecessor ID).
            # 心跳补读可能先看到"被裁剪后剩下的后缀"，而对应实时通知
            # 还没到（也就还没见到通知里携带的前驱 ID）。此时无法证明
            # 补读帧和已投递部分是连续的，先标记为 unverified，等实时
            # 通知到了再验证；验证不过就抛 _SessionHistoryGap。
            if anchor is None:
                if (
                    await self.history_status(self.validated_session)
                    != "current"
                ):
                    self.unverified.add(rows[0][0])
            else:
                head = await self.bus.log_read(self.key, max_count=1)
                if (
                    not head
                    or rows[0][0] == head[0][0]
                    or self.bus.log_cursor_precedes(anchor, head[0][0])
                ):
                    self.unverified.add(rows[0][0])
        return rows

    async def read_initial(self) -> None:
        """Read all pages up to the live subscription or the end of the log.

        分页读满：一直补读到"追尾"（读到的最后一条已经在实时队列里，
        说明录像带和门铃已汇合）或读到日志末尾为止。
        """
        rows = await self.read()
        while rows and rows[-1][0] not in self.queued:
            rows = await self.read()

    async def history_status(self, session_id: str) -> str:
        """Check the durable cursor after buffering the initial replay.

        初始回放缓冲完成后，核对持久化游标，返回三种历史状态：
        - "changed"：持久化游标已不等于客户端带来的 after（客户端
          的断点太旧/已被裁掉，需要重新拉历史）；
        - "pending"：日志满且会话仍在运行——满日志可能从半截回复
          开始，缺的前缀要等下一次 checkpoint 才有；
        - "current"：历史完整可用。
        """
        full = len(self.pending) >= MessageBusKeys.SESSION_REPLAY_MAX_LEN
        running = full and await self.bus.is_locked(
            MessageBusKeys.session_lock(session_id),
        )
        cursor = await self.bus.registry_get(
            MessageBusKeys.session_event_checkpoint(session_id),
            MessageBusKeys.SESSION_EVENT_CURSOR_FIELD,
        )
        if cursor != self.cursor:
            return "changed"
        # A full log can start mid-reply. The next checkpoint contains the
        # missing prefix, while the retained suffix alone cannot restore it.
        # 满容量的日志可能从回复中段开始。缺失的前缀在下一次
        # checkpoint 里才有，仅靠保留下来的后缀无法还原。
        return "pending" if running else "current"

    def advance(self, entry_id: str) -> None:
        """Retain recent IDs for late notifications after a checkpoint trim.

        推进已投递游标；同时把旧游标留在 recent 环形集合里——
        checkpoint 裁剪后迟到的实时通知还能靠它去重。
        """
        if self.cursor is not None:
            self.recent[self.cursor] = None
            if len(self.recent) > MessageBusKeys.SESSION_REPLAY_MAX_LEN:
                self.recent.popitem(last=False)
        self.cursor = entry_id

    async def _locate(self, entry_id: str) -> str | None:
        """Buffer the target or find its first surviving log successor.

        把目标帧补读进缓冲；若目标已被裁剪，找出它在日志里幸存的
        第一个后继帧 id（用于判断顺序/缺口）。返回 None 表示目标
        已在缓冲中。
        """
        if entry_id in self.pending:
            return None
        rows = await self.read()
        if entry_id in self.pending:
            return None
        following = await self.bus.log_read(
            self.key,
            since=entry_id,
            max_count=1,
        )
        successor = following[0][0] if following else None
        if not rows and successor is None:
            return None
        while entry_id not in self.pending and successor not in self.pending:
            if not await self.read():
                break
        return successor

    async def frames(self, item: dict) -> AsyncGenerator[str, None]:
        """Encode the missing log entries and the live notification as SSE.

        把"缺失的日志帧 + 本次实时通知"编码成 SSE 文本帧
        （``data: {json}\n\n``）逐条产出。
        """
        if (entry_id := item.get("_entry_id")) is not None:
            self.queued.discard(entry_id)
        async for payload in self.deliver(item):
            data = json.dumps(payload, ensure_ascii=False)
            yield f"data: {data}\n\n"

    async def deliver(self, item: dict) -> AsyncGenerator[dict, None]:
        """Yield through the notified ID, including any missed broadcasts.

        按序产出直到本次通知的 ID 为止的所有帧，中间补上漏掉的广播。
        这是回放合并的核心裁决逻辑：去重 → 验证前驱连续性 → 按序补洞
        → 缺口无法弥合则抛 _SessionHistoryGap 让客户端重连。
        """
        entry_id = item.get("_entry_id")
        if entry_id is None:
            # 没有 entry id 的帧（如纯广播事件）不参与排序，直接透传。
            yield item
            return
        if entry_id == self.cursor or entry_id in self.recent:
            # 已投递过（录像带补读和实时门铃会送来同一帧），去重。
            return

        # An explicit null predecessor proves this is the first entry. A
        # missing field on an older publisher provides no ordering evidence.
        # 显式的 null 前驱证明这是首帧；老版本发布者缺失该字段则
        # 提供不了任何顺序证据，只能走后面的补读定位逻辑。
        if (
            "_previous_entry_id" in item
            and item["_previous_entry_id"] == self.cursor
        ):
            self.pending.pop(entry_id, None)
            self.unverified.discard(entry_id)
            self.advance(entry_id)
            yield session_event_payload(item)
            return
        successor = await self._locate(entry_id)
        trimmed = entry_id not in self.pending
        # 目标帧已被裁掉且它比已投递游标还旧 → 陈旧通知，直接丢弃。
        if trimmed and self.cursor is not None:
            older = self.bus.log_cursor_precedes(entry_id, self.cursor)
            if older or (
                older is None
                and successor is not None
                and successor not in self.pending
            ):
                return
        previous = item.get("_previous_entry_id")
        if trimmed and self.unverified and previous is None:
            raise _SessionHistoryGap
        if (
            previous is not None
            and previous != self.cursor
            and previous not in self.pending
            and previous not in self.recent
        ):
            raise _SessionHistoryGap
        # 按序清空缓冲：把通知帧之前积压的日志帧先全部投递出去。
        while self.pending:
            first = next(iter(self.pending), entry_id)
            # A second trim can remove the snapshot's records as well.
            # Their queued live copies still establish their order.
            # 第二次裁剪可能把快照里的记录也删了；它们已排队的实时
            # 副本仍能确立顺序。
            if trimmed:
                precedes = self.bus.log_cursor_precedes(entry_id, first)
                if precedes or (
                    precedes is None
                    and (first == successor or first in self.queued)
                ):
                    break
            key, payload = self.pending.popitem(last=False)
            # A trimmed log alone cannot bridge this gap. The subscription
            # barrier lets queued adjacent notifications fill it first.
            # 单靠被裁剪的日志无法弥合这个缺口；订阅屏障让排队的
            # 相邻实时通知先补上它。补不上就是真缺口。
            if key in self.unverified:
                raise _SessionHistoryGap
            self.advance(key)
            yield payload
            if key == entry_id:
                return
        # A checkpoint trimmed this event. Use its live payload before
        # delivering any retained successors.
        # checkpoint 已把这条事件从日志裁掉：直接用实时通知自带的
        # payload 投递，先于任何保留下来的后继帧。
        self.advance(entry_id)
        yield session_event_payload(item)


async def _worker_still_asking(
    storage: StorageBase,
    user_id: str,
    worker_agent_id: str,
    worker_session_id: str,
    reply_id: str,
) -> bool:
    """Return whether a worker session is still parked on the ASKING
    tool call identified by ``reply_id``.

    判断 worker 会话是否仍停靠在 ``reply_id`` 标识的 ASKING 工具调用上
    （即是否还在等用户确认）。

    This is the reconcile-on-read check (design §3.5): the worker
    session's own ``state.context`` is the single source of truth for
    "does this confirmation still need answering". A leader-side
    pending projection whose worker has already resolved / cancelled
    the call is a ghost and must not be replayed.

    这是"读时对齐"检查（设计文档 §3.5）：worker 会话自己的
    ``state.context`` 是"这个确认是否还需要回答"的唯一事实来源。
    leader 侧挂起的投影若对应的 worker 已解决/取消了该调用，就是
    幽灵记录，绝不能回放给前端。

    Mirrors the wakeup guard in
    :meth:`ChatService._run_impl` — a request is "still asking" when
    the tail ``AssistantMsg`` of the worker carries a tool call in
    ``ASKING`` or ``SUBMITTED`` state for the matching ``reply_id``.

    与 :meth:`ChatService._run_impl` 里的唤醒守卫逻辑一致——当 worker
    上下文尾部的 ``AssistantMsg`` 带有匹配 ``reply_id`` 且处于
    ``ASKING`` 或 ``SUBMITTED`` 状态的工具调用时，判定"仍在询问"。

    Args:
        storage (`StorageBase`):
            Application storage.
            应用存储。
        user_id (`str`):
            The owner user id.
            属主用户 id。
        worker_agent_id (`str`):
            The worker agent that owns the session.
            拥有该会话的 worker agent。
        worker_session_id (`str`):
            The worker session to inspect.
            要检查的 worker 会话。
        reply_id (`str`):
            The reply id the pending request belongs to.
            挂起请求所属的回复 id。

    Returns:
        `bool`:
            ``True`` if the worker is still awaiting confirmation for
            ``reply_id``; ``False`` otherwise (resolved, cancelled, or
            the session/record is gone).
            worker 仍在等待 ``reply_id`` 的确认时为 ``True``；否则
            （已解决、已取消、或会话/记录已不存在）为 ``False``。
    """
    session = await storage.get_session(
        user_id,
        worker_agent_id,
        worker_session_id,
    )
    if session is None or not session.state.context:
        return False
    last_msg = session.state.context[-1]
    if last_msg.role != "assistant" or last_msg.id != reply_id:
        return False
    return any(
        tc.state in (ToolCallState.ASKING, ToolCallState.SUBMITTED)
        for tc in last_msg.get_content_blocks("tool_call")
    )


@session_router.get(
    "/{session_id}/stream",
    summary="Subscribe to a session's event stream (SSE)",
    response_description="Server-Sent Events stream of AgentEvent objects",
)
async def stream_session_events(
    session_id: str,
    agent_id: str = Query(description="Agent the session belongs to."),
    after: str
    | None = Query(
        None,
        description=("Replay only events after this checkpoint cursor."),
    ),
    user_id: str = Depends(get_current_user_id),
    storage: StorageBase = Depends(get_storage),
    message_bus: MessageBus = Depends(get_message_bus),
    replay_notice: bool = False,
    validate_history: bool = False,
) -> StreamingResponse:
    """Subscribe to a session's live event stream.

    订阅会话的实时事件流（SSE，Server-Sent Events）。

    Returns a ``text/event-stream`` that first replays any buffered
    events from the current run's replay log (if a run is in progress
    or just finished), then streams live events as they are produced
    by :meth:`ChatService.run`. The connection stays open
    until the client disconnects — subsequent runs on the same session
    are delivered over the same connection.

    返回 ``text/event-stream``：先从当前运行的回放日志（Stream 录像带）
    补发缓冲事件（若运行正在进行或刚结束），再持续推送
    :meth:`ChatService.run` 产生的实时事件。连接保持打开直到客户端
    断开——同一会话后续的多次运行都走这同一条连接。

    A heartbeat comment frame (``:\\n\\n``) is sent every 30 seconds to
    keep the connection alive through reverse proxies.

    每 30 秒发一个心跳注释帧（``:\n\n``），防止反向代理掐掉空闲连接。

    Args:
        session_id (`str`):
            The session to subscribe to.
            要订阅的会话。
        agent_id (`str`):
            The agent that owns the session (used for ownership
            validation).
            拥有该会话的 agent（用于归属校验）。
        after (`str | None`):
            Persisted replay cursor returned by the messages endpoint.
            messages 端点返回的持久化回放游标（断线重连的断点）。
        user_id (`str`):
            Injected authenticated user id.
            注入的已认证用户 id。
        storage (`StorageBase`):
            Injected storage backend (ownership check only).
            注入的存储后端（仅做归属检查）。
        message_bus (`MessageBus`):
            Injected message bus (replay + live subscription).
            注入的消息总线（回放 + 实时订阅）。
        replay_notice (`bool`):
            Send an SSE comment when the initial replay is complete.
            初始回放完成时发一条 SSE 注释通知。
        validate_history (`bool`):
            Verify the client's history cursor, including an empty cursor.
            校验客户端的历史游标（包括空游标的情况）。

    Returns:
        `StreamingResponse`:
            SSE stream of AgentEvent frames + periodic heartbeats.
            AgentEvent 帧 + 周期心跳组成的 SSE 流。
    """
    # ----------------------------------------------------------------------
    # 【Python 语法速查 · 给 Java 背景的读者】
    # 本方法几乎集齐了 Python 异步编程的全部典型写法，先在这里集中解释，
    # 下面具体行再逐一点一下。读懂这个块，整个方法就只剩业务顺序了。
    #
    # 1) `async def` 定义"协程"(coroutine)：调用它不会立刻跑完，遇到
    #    `await` 就挂起、把执行权还给事件循环，等结果就绪再从挂起处继续。
    #    ≈ Java 的 CompletableFuture / 虚拟线程，但 Python 必须显式写
    #    `await` 才真正等待；漏写只会拿到一个"未来对象"，不会执行。
    # 2) `yield` 让函数变成"生成器"：吐出一个值后暂停，调用方要下一个
    #    值时从暂停处继续（惰性求值，不是先攒完 list 再返回）。
    #    `async def` + `yield` = 异步生成器，每次吐值前还能 `await`。
    #    ≈ Java 的 Iterator/Stream，但支持"边等边吐"。返回类型注解
    #    `AsyncGenerator[str, None]` = 吐出 str、不接收外部 send 的值。
    #    注意：生成器里的 `return` 只表示"结束迭代"，不返回任何值。
    # 3) `async for x in y`：消费"异步迭代器"，每取一个元素都允许挂起
    #    等待；普通 `for` 只能遍历已在内存里的东西。
    # 4) `str | None`：联合类型注解 ≈ Java 的 Optional<String>（None ≈
    #    null）。注解只是说明与静态检查用，运行时不强制。
    # 5) `Query(...)` / `Depends(...)` 写在默认参数位置：FastAPI 的依赖
    #    注入标记，HTTP 请求进来时由框架自动填实参（≈ Spring 的
    #    @RequestParam / @Autowired 方法参数注入），并不是真的默认值。
    # 6) 参数列表里单独一个 `*`：它后面的参数必须用"关键字"传参。
    # 7) `:=` 海象运算符：在表达式里顺手赋值，如
    #    `if (x := d.get("k")) is not None` = 先取出来判空、后面还能用 x。
    # 8) `f"..."` f-string：字符串内 `{变量}` 直接插值 ≈ Java 的
    #    String.formatted / 文本块插值。
    # 9) 函数里再 `def` 函数 = 闭包，内层能捕获外层局部变量；只读不用
    #    声明，要"改写"外层变量必须写 `nonlocal 变量名`，否则 Python 会
    #    把它当成内层新建的局部变量。
    # 10) 缩进即代码块（没有 {}）；`try/finally` 的 finally 在正常结束、
    #     抛异常、甚至协程被取消时都必定执行——本方法靠它清理后台任务。
    # 11) `except XxxError` 捕获指定异常类型 ≈ catch (XxxError e)；
    #     `asyncio.CancelledError` 是协程被 cancel() 时抛出的特殊异常。
    # ----------------------------------------------------------------------
    # `await` = 挂起等待这个异步调用完成（≈ future.get()）。
    # 先做归属校验：会话不存在直接抛 HTTPException（≈ 抛异常由框架
    # 的 @ExceptionHandler 转成 404 响应），后面的代码一行都不会执行。
    existing = await storage.get_session(user_id, agent_id, session_id)
    if existing is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Session '{session_id}' not found.",
        )

    # 定义一个"异步生成器"函数：注意这里只是 def（定义），还没执行。
    # 它会在下面被 StreamingResponse 拿去迭代，每 yield 一个字符串，
    # FastAPI 就把这一帧写给 HTTP 客户端——这就是 SSE 长连接的本体。
    # Java 类比：把一个 Supplier<Iterator<String>> 交给响应体，框架
    # 边迭代边往 ServletOutputStream 写，不缓冲、不一次性返回。
    async def _sse_generator() -> AsyncGenerator[str, None]:
        events_key = MessageBusKeys.session_events(session_id)
        # asyncio.Event = 一次性门闩 ≈ CountDownLatch(1)：
        # wait() 会一直挂起，直到某处调用 set() 把它打开。
        # 这里用于"订阅已建立"的就绪信号（先订阅后回放的关键）。
        ready = asyncio.Event()
        legacy_barrier = _LegacySessionBarrier(message_bus, events_key)
        # Callable[[], Awaitable[None]] 是"无参、返回可等待对象"的函数
        # 类型注解 ≈ Java 的 Supplier<CompletableFuture<Void>>。
        # 注意后面 register_barrier 会用 nonlocal 改写这个 flush。
        flush: Callable[[], Awaitable[None]] = legacy_barrier.flush
        # feeder 协程 → SSE 生成器的进程内队列（≈ BlockingQueue，
        # None 是"订阅结束"的毒丸哨兵）。
        # asyncio.Queue[...] 的方括号是泛型注解 ≈ Queue<Optional<Dict>>；
        # 无参构造 = 无界队列。put/get 是 await 版（会挂起等待），
        # put_nowait/get_nowait 是不阻塞版（没有就抛异常）。
        queue: asyncio.Queue[dict | None] = asyncio.Queue()

        replay = _SessionEventReplay(message_bus, events_key, after)

        # 又是一个内部定义的"异步生成器"（闭包：能直接用到外层的
        # replay / queue / flush / feeder_task 等变量）。
        # 参数里的 `*` 表示 notify 必须用关键字传：replay_snapshot(notify=True)。
        async def replay_snapshot(
            *,
            notify: bool = False,
        ) -> AsyncGenerator[str, None]:
            """Merge a fixed log snapshot with pending live notifications.

            把一份固定的日志快照与积压的实时通知合并投递。
            """
            # `reversed(...)` 拿反向迭代器，`next(迭代器, None)` 取第一个
            # 且取不到时给默认值 None —— 合起来就是"取 pending 最后一个
            # 元素，空集合则返回 None"。≈ Java 里 list.isEmpty() ? null :
            # list.get(list.size()-1)。
            last_id = next(reversed(replay.pending), None)
            if last_id is None and not notify:
                return  # 生成器里 return = 直接结束迭代（无返回值）
            # The subscription can still hold trimmed frames even when the
            # feeder queue is empty. Its ordered marker covers both buffers.
            # 即使 feeder 队列已空，订阅内部可能还压着被裁剪的帧；
            # 有序标记（屏障）能同时覆盖这两个缓冲区。
            # `ensure_future(协程)` = 把协程包装成 Task 并交给事件循环
            # 后台调度，立刻返回一个"句柄" ≈ executor.submit() 返回
            # Future。下面才能同时等它和 feeder_task。
            flushing = asyncio.ensure_future(flush())
            try:
                # Task.done() ≈ Future.isDone()，非阻塞地看一眼状态。
                while not flushing.done():
                    # asyncio.wait 等一组任务：返回 (已完成集合, 未完成集合)，
                    # 这里用 `_` 接收不关心的第二个返回值（`_` 是哑变量约定）。
                    # FIRST_COMPLETED ≈ CompletableFuture.anyOf()：
                    # 任一完成或超时就返回；timeout 到点返回空集合。
                    done, _ = await asyncio.wait(
                        (flushing, feeder_task),
                        timeout=_HEARTBEAT_INTERVAL_SECS,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    if feeder_task in done and not flushing.done():
                        return
                    if not done:
                        # 三元表达式写在 yield 后面 = 按条件选一帧吐出。
                        # `:\n\n` 是 SSE 注释帧（冒号开头），客户端会忽略，
                        # 只用来给反代/浏览器"保活"。
                        yield ": replay-pending\n\n" if notify else ":\n\n"
                try:
                    await flushing  # 取任务结果；若它内部抛异常会在这里冒出来
                except TimeoutError as exc:
                    # `raise A from B` = 抛出 A 并保留 B 作为原因链
                    # ≈ Java 的 new A(B)（异常 cause）。
                    raise _SessionBarrierTimeout from exc
            finally:
                # 无论如何都要收尾：cancel() 请求取消任务（≈
                # Future.cancel(true)，协程会在下一个 await 点抛
                # CancelledError）；gather(..., return_exceptions=True)
                # 等待它真正结束且把异常当结果吞掉，避免"任务未回收"警告。
                flushing.cancel()
                await asyncio.gather(flushing, return_exceptions=True)
            # 屏障确认后排空当前队列：期间到达的实时帧按序合并投递。
            # 遇到毒丸 None 要放回去，让主循环也能看到结束信号。
            # qsize() 是进入循环时拍下的快照，排空固定次数，避免
            # 边取边有新帧导致循环永不结束。`_` 同上：不用循环下标。
            for _ in range(queue.qsize()):
                item = queue.get_nowait()  # 非阻塞取，前面已确认有货
                if item is None:
                    queue.put_nowait(None)  # 放回去给别人看
                    break
                # `async for` = 迭代一个异步生成器，每轮可挂起等待。
                # replay.frames(item) 本身是异步生成器，吐出的是
                # 已经格式化好的 SSE 字符串帧（`data: {...}\n\n`）。
                async for frame in replay.frames(item):
                    yield frame  # 把内层生成器的帧"透传"给外层调用方
            if last_id is not None and last_id in replay.pending:
                async for frame in replay.frames({"_entry_id": last_id}):
                    yield frame
            if notify and not feeder_task.done():
                yield ": replay-complete\n\n"

        # 普通（非 async）内部函数，作为回调交给消息总线：它不接受
        # await，所以里面只能用 ready.set() 这种同步操作。
        def register_barrier(callback: Callable[[], Awaitable[None]]) -> None:
            # 后端支持内置屏障时，用后端的冲刷回调替换 legacy 版。
            # nonlocal：声明 flush 来自外层函数作用域，这里要"改写"它；
            # 少了这行 Python 会当成内层新建局部变量，外层 flush 不变。
            nonlocal flush
            flush = callback
            ready.set()  # 打开门闩，唤醒下面 await ready.wait() 的地方

        async def _feeder() -> None:
            """Read from the bus subscription and forward to the queue.

            Pushes ``None`` as a sentinel when the subscription ends
            (which in practice only happens if the bus shuts down).

            从总线订阅读事件并转发进本地队列。订阅结束时压入 ``None``
            哨兵（实际上只有总线关闭才会发生）。生产者-消费者模式：
            feeder 是唯一生产者，SSE 主循环是唯一消费者。
            """
            # 注意传参 `ready.set` / `register_barrier`：函数名后面没括号，
            # 表示传的是"函数对象本身"（≈ Java 的方法引用 Class::method），
            # 不是调用结果。由订阅端在合适时机回调它们。
            try:
                # 异步迭代订阅流：没事件时挂起等待，来一个事件跑一轮循环体。
                async for evt in _subscribe_session_events(
                    message_bus,
                    events_key,
                    ready.set,
                    register_barrier,
                ):
                    if legacy_barrier.consume(evt):
                        continue  # 屏障自发的标记帧，自己吃掉不往下游传
                    # `:=` 海象运算符：从字典取 _entry_id 并赋给 entry_id，
                    # 紧接着判非空。≈ Java 里先取变量再 if (x != null)。
                    if (entry_id := evt.get("_entry_id")) is not None:
                        replay.queued.add(entry_id)  # 登记"已见"，用于去重
                    # await 版 put：队列无界所以基本不阻塞，但保持
                    # "生产者可通过挂起让出执行权"的语义。
                    await queue.put(evt)
            except asyncio.CancelledError:
                # 被下面 finally 里的 feeder_task.cancel() 取消时走这里；
                # `pass` = 什么都不做（Python 没有空 catch 块，必须写语句）。
                pass
            finally:
                # 毒丸哨兵：无论正常结束还是被取消，都往队列压一个 None，
                # 让主循环能明确知道"订阅结束了"，而不是永远干等。
                await queue.put(None)

        # create_task 把协程提交到事件循环"后台并发跑"，立即返回 Task
        # 句柄 ≈ executor.submit(callable) 得到 Future。此时 _feeder 已经
        # 开始运行，下面主流程与它并行推进（这就是"先订阅"的实现）。
        # name= 只是给任务起个调试名（f-string 插值 session_id）。
        feeder_task = asyncio.create_task(
            _feeder(),
            name=f"sse-feeder:{session_id}",
        )

        try:
            # Subscribe first, then replay. Events arriving across that
            # seam are present in both paths and deduplicated by entry id.
            # 先订阅、后回放（顺序不能反！）。恰好落在两条路径接缝上的
            # 事件会两边都出现，靠 entry id 去重。若先回放后订阅，接缝
            # 期间的事件就两边都没有——会丢事件。
            # wait_for = 给一次 await 加超时（≈ future.get(5, SECONDS)，
            # 超时抛 asyncio.TimeoutError）。ready.wait() 会挂起，直到
            # 订阅端回调 ready.set() 或 register_barrier() 打开门闩。
            await asyncio.wait_for(
                ready.wait(),
                timeout=_SUBSCRIBE_TIMEOUT_SECS,
            )
            await replay.read_initial()  # 读一次固定的日志快照（录像带）
            if validate_history:
                history = await replay.history_status(session_id)
                # f-string 插值，吐一帧 SSE 注释告知客户端历史校验结果。
                yield f": history-{history}\n\n"
                if history != "current":
                    return  # 历史不对就结束迭代（连接关闭），让客户端重连
                replay.validated_session = session_id
            # 消费另一个异步生成器，把它吐出的帧原样转发给调用方。
            # notify=... 正是上面 `*` 强制的关键字参数。
            async for frame in replay_snapshot(notify=replay_notice):
                yield frame

            # Inject pending subagent HITL cards projected onto this
            # session as a team leader. These live in a durable registry,
            # outside the replay log.
            # 注入投影到本会话（作为团队 leader）的、子 agent 挂起的
            # HITL 确认卡片。它们存在持久化注册表里，不在回放日志中，
            # 所以要在回放结束后单独补发；补发前用"读时对齐"检查剔除
            # worker 已解决/取消的幽灵卡片。
            projection = SessionProjection(message_bus)
            for payload in await projection.list(
                session_id,
                SubagentHitlProjector.KIND,
            ):
                if not await _worker_still_asking(
                    storage,
                    user_id,
                    payload["worker_agent_id"],
                    payload["worker_session_id"],
                    payload["reply_id"],
                ):
                    await projection.delete(
                        session_id,
                        SubagentHitlProjector.KIND,
                        SubagentHitlProjector.entry_id(
                            payload["worker_session_id"],
                            payload["reply_id"],
                        ),
                    )
                    continue
                custom = CustomEvent(
                    name=SubagentHitlProjector.EVT_REQUIRE,
                    value=payload,
                )
                # model_dump(mode="json") 把 Pydantic 对象转成可序列化 dict
                # （≈ Jackson 把 POJO 转 Map）；json.dumps 再转成字符串，
                # ensure_ascii=False 让中文不变成 \uXXXX 转义。
                data = json.dumps(
                    custom.model_dump(mode="json"),
                    ensure_ascii=False,
                )
                # SSE 数据帧格式：data: <json> 后跟两个换行表示一帧结束。
                yield f"data: {data}\n\n"

            # 稳态主循环：有帧就发帧；没帧就限时等待；等到心跳时刻
            # 就补读一次录像带（兜底捡漏掉的广播）并发心跳注释帧。
            # get_running_loop() 取当前事件循环；loop.time() 是单调时钟
            # （≈ System.nanoTime()，不受系统时间调整影响，只算间隔）。
            loop = asyncio.get_running_loop()
            next_check = loop.time() + _HEARTBEAT_INTERVAL_SECS
            while True:  # 服务端不主动断，靠客户端断开来终止
                remaining = next_check - loop.time()
                if not queue.empty():
                    # Already queued frames may have been trimmed from the log.
                    # 已排队的帧可能已被从日志裁掉（deliver 里有兜底）。
                    item = queue.get_nowait()
                elif remaining > 0:
                    try:
                        # 队列空且还没到心跳时刻：限时挂起等待新帧，
                        # 超时时间是"距下次心跳还剩多久"，一举两得。
                        item = await asyncio.wait_for(queue.get(), remaining)
                    except asyncio.TimeoutError:
                        continue  # 超时就回到循环顶部重算 remaining
                else:
                    # 到点了：补读录像带兜底（防止 Pub/Sub 广播漏帧），
                    # 发一帧心跳注释，然后重置计时器继续循环。
                    await replay.read()
                    async for frame in replay_snapshot():
                        yield frame
                    next_check = loop.time() + _HEARTBEAT_INTERVAL_SECS
                    yield ":\n\n"
                    continue
                if item is None:
                    # 毒丸哨兵：订阅结束（总线关闭），收尾退出。
                    break
                # replay.frames 负责去重/验前驱/补洞，并格式化成 SSE 帧；
                # 这里只是把内部生成器吐出的帧逐个透传出去。
                async for frame in replay.frames(item):
                    yield frame
        # 两个自定义异常类（≈ Java 里 extends Exception 的业务异常），
        # 由 replay.frames / replay_snapshot 在"宁断不丢"时抛出。
        except _SessionHistoryGap:
            # 历史出现不可弥合的缺口：告知客户端历史状态后关闭，
            # 客户端应重拉 /messages 拿新游标再重连。
            checkpoint = await message_bus.registry_get(
                MessageBusKeys.session_event_checkpoint(session_id),
                MessageBusKeys.SESSION_EVENT_CURSOR_FIELD,
            )
            # 条件表达式（三元）：条件成立取 "changed"，否则取 "pending"。
            history = "changed" if checkpoint != after else "pending"
            yield f": history-{history}\n\n"
            return  # 生成器 return = 结束迭代，SSE 连接随之关闭
        except _SessionBarrierTimeout:
            # Close without advancing past unconfirmed live events.
            # 直接关闭，绝不越过未确认的实时事件推进游标（宁断不丢）。
            return
        finally:
            # 无论正常结束、抛异常、还是客户端断开导致生成器被关闭，
            # 都必定执行：取消后台 feeder 协程，防止任务泄漏。
            # 客户端断开时框架会 aclose() 这个异步生成器，触发
            # GeneratorExit，finally 依然生效——这是长连接不漏资源的关键。
            feeder_task.cancel()
            try:
                await feeder_task  # 等它真正停下（会抛 CancelledError）
            except asyncio.CancelledError:
                pass  # 取消是预期行为，吞掉不算错误

    # 注意传的是 `_sse_generator()`（调用异步生成器函数，得到生成器
    # 对象），不是 `await` 它的结果：框架会自己迭代它、边吐边写。
    # media_type 决定响应头 Content-Type: text/event-stream，浏览器
    # DevTools 正是据此把请求归类成 eventsource 并显示 EventStream 标签。
    return StreamingResponse(
        _sse_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            # 告诉 Nginx 等反代不要缓冲本响应，事件要即到即发。
            "X-Accel-Buffering": "no",
        },
    )
