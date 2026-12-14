# -*- coding: utf-8 -*-
# pylint: disable=too-many-public-methods
"""The storage base class.

存储层抽象基类。

与 message_bus（实时传输）刻意分离：StorageBase 负责*持久化*记录
（凭证、MCP、技能、agent、会话、消息、定时计划、渠道、SOP、团队、
知识库、语音配置等），后端可以是 SQL 数据库或 Redis。
"""
from abc import ABC, abstractmethod
from datetime import datetime, timedelta
from typing import Any, Self


from ._model import (
    AgentRecord,
    ChannelRecord,
    CredentialRecord,
    KnowledgeBaseRecord,
    KnowledgeDocumentRecord,
    KnowledgeDocumentStatus,
    MCPRecord,
    ScheduleRecord,
    SessionRecord,
    SessionConfig,
    SessionOrigin,
    SkillRecord,
    SOPRecord,
    SOPRunRecord,
    TeamRecord,
    VoiceProfileRecord,
)
from ._model._session_list import SessionListItem
from ...credential import CredentialBase
from ...message import Msg
from ...sop import SOPPhase, SOPRunState
from ...state import AgentState


class StorageBase(ABC):
    """The storage abstract base class.

    存储抽象基类。所有读写方法都以 user_id 界定归属（owner-scoped）。"""

    async def __aenter__(self) -> Self:
        """Start the storage backend (open connection pool, etc.).

        启动存储后端（打开连接池等）。"""
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: Any,
    ) -> None:
        """Shut down the storage backend.

        关闭存储后端。"""
        await self.aclose()

    async def aclose(self) -> None:
        """Release underlying connection resources. Default is a no-op.

        释放底层连接资源。默认实现为空操作。"""

    @abstractmethod
    async def upsert_credential(
        self,
        user_id: str,
        credential_data: CredentialBase,
    ) -> str:
        """Create or update a credential in the storage.

        在存储中创建或更新一条凭证。

        Args:
            user_id (`str`):
                The user id.
                用户 id。
            credential_data (`CredentialBase`):
                The credential data.
                凭证数据。

        Returns:
            `str`:
                The credential id.
                凭证 id。
        """

    @abstractmethod
    async def list_credentials(self, user_id: str) -> list[CredentialRecord]:
        """List all credentials for a given user.

        列出某用户的全部凭证。

        Args:
            user_id (`str`):
                The user id.
                用户 id。

        Returns:
            `list[CredentialRecord]`:
                List of all credentials for a given user.
                该用户的全部凭证记录列表。
        """

    @abstractmethod
    async def get_credential(
        self,
        user_id: str,
        credential_id: str,
    ) -> CredentialRecord | None:
        """Fetch a single credential record by id.

        按 id 读取单条凭证记录。

        Args:
            user_id (`str`): The owner user id. 归属用户 id。
            credential_id (`str`): The credential id. 凭证 id。

        Returns:
            `CredentialRecord | None`: The record, or ``None`` if not found.
                记录本身；未找到时为 ``None``。
        """

    @abstractmethod
    async def delete_credential(
        self,
        user_id: str,
        credential_id: str,
    ) -> bool:
        """Delete a credential.

        删除一条凭证。

        Args:
            user_id (`str`):
                The user id.
                用户 id。
            credential_id (`str`):
                The credential id.
                凭证 id。

        Returns:
            `bool`:
                True if deleted, False if not found.
                删除成功为 True；未找到为 False。
        """

    @abstractmethod
    async def upsert_mcp(self, user_id: str, mcp_record: MCPRecord) -> str:
        """Create or update an installed-MCP record.

        创建或更新一条已安装 MCP 记录。

        The record's ``client.name`` is unique per user — the workspace
        relation is derived by joining on it — so writing a name another
        record already holds is an error rather than an overwrite.

        记录的 ``client.name`` 在同一用户下唯一——工作区与 MCP 的
        关联是靠名字 join 推导的——因此写入一个已被其他记录占用的
        名字会报错，而不是覆盖。

        Args:
            user_id (`str`):
                The user id.
                用户 id。
            mcp_record (`MCPRecord`):
                The record to write. Its ``id`` decides create vs update.
                要写入的记录。其 ``id`` 决定是新建还是更新。

        Returns:
            `str`:
                The MCP record id.
                MCP 记录 id。

        Raises:
            `ValueError`:
                When another record of this user already uses the name.
                该用户的另一条记录已占用此名字时。
        """

    @abstractmethod
    async def list_mcps(self, user_id: str) -> list[MCPRecord]:
        """List every MCP a user has installed, enabled or not.

        列出用户安装的所有 MCP（无论是否启用）。

        Args:
            user_id (`str`):
                The user id.
                用户 id。

        Returns:
            `list[MCPRecord]`:
                All installed-MCP records for the user.
                该用户全部已安装 MCP 记录。
        """

    @abstractmethod
    async def get_mcp(self, user_id: str, mcp_id: str) -> MCPRecord | None:
        """Fetch a single installed-MCP record by id.

        按 id 读取单条已安装 MCP 记录。

        Args:
            user_id (`str`):
                The owner user id.
                归属用户 id。
            mcp_id (`str`):
                The record id.
                记录 id。

        Returns:
            `MCPRecord | None`:
                The record, or ``None`` if not found.
                记录本身；未找到时为 ``None``。
        """

    @abstractmethod
    async def get_mcp_by_name(
        self,
        user_id: str,
        name: str,
    ) -> MCPRecord | None:
        """Fetch an installed-MCP record by its MCP name.

        按 MCP 名字读取已安装 MCP 记录。

        This is the lookup the workspace relation is derived through —
        a workspace holds names, not record ids.

        工作区关联正是通过这个查找推导的——工作区保存的是名字，
        不是记录 id。

        Args:
            user_id (`str`):
                The owner user id.
                归属用户 id。
            name (`str`):
                The MCP name, i.e. ``record.client.name``.
                MCP 名字，即 ``record.client.name``。

        Returns:
            `MCPRecord | None`:
                The record, or ``None`` if the user has no MCP so named.
                记录本身；用户没有同名 MCP 时为 ``None``。
        """

    @abstractmethod
    async def delete_mcp(self, user_id: str, mcp_id: str) -> bool:
        """Delete an installed-MCP record.

        删除一条已安装 MCP 记录。

        Args:
            user_id (`str`):
                The user id.
                用户 id。
            mcp_id (`str`):
                The record id.
                记录 id。

        Returns:
            `bool`:
                True if deleted, False if not found.
                删除成功为 True；未找到为 False。
        """

    @abstractmethod
    async def upsert_skill(
        self,
        user_id: str,
        skill_record: SkillRecord,
    ) -> str:
        """Create or update an installed-skill record.

        创建或更新一条已安装技能记录。

        The record's ``name`` is unique per user, for the same reason
        MCP names are: a workspace refers to a skill by name.

        记录的 ``name`` 在同一用户下唯一，原因与 MCP 名字相同：
        工作区是按名字引用技能的。

        Args:
            user_id (`str`):
                The user id.
                用户 id。
            skill_record (`SkillRecord`):
                The record to write. Its ``id`` decides create vs update.
                要写入的记录。其 ``id`` 决定是新建还是更新。

        Returns:
            `str`:
                The skill record id.
                技能记录 id。

        Raises:
            `ValueError`:
                When another record of this user already uses the name.
                该用户的另一条记录已占用此名字时。
        """

    @abstractmethod
    async def list_skills(self, user_id: str) -> list[SkillRecord]:
        """List every skill a user has installed, enabled or not.

        列出用户安装的所有技能（无论是否启用）。

        Named apart from the workspace's ``list_skills`` because these
        are library records, not skills present in any workspace.

        与工作区的 ``list_skills`` 区分命名：这里是"技能库"记录，
        不是某个工作区里实际存在的技能。

        Args:
            user_id (`str`):
                The user id.
                用户 id。

        Returns:
            `list[SkillRecord]`:
                All installed-skill records for the user.
                该用户全部已安装技能记录。
        """

    @abstractmethod
    async def get_skill(
        self,
        user_id: str,
        skill_id: str,
    ) -> SkillRecord | None:
        """Fetch a single installed-skill record by id.

        按 id 读取单条已安装技能记录。

        Args:
            user_id (`str`):
                The owner user id.
                归属用户 id。
            skill_id (`str`):
                The record id.
                记录 id。

        Returns:
            `SkillRecord | None`:
                The record, or ``None`` if not found.
                记录本身；未找到时为 ``None``。
        """

    @abstractmethod
    async def get_skill_by_name(
        self,
        user_id: str,
        name: str,
    ) -> SkillRecord | None:
        """Fetch an installed-skill record by its skill name.

        按技能名字读取已安装技能记录。

        Args:
            user_id (`str`):
                The owner user id.
                归属用户 id。
            name (`str`):
                The skill name.
                技能名字。

        Returns:
            `SkillRecord | None`:
                The record, or ``None`` if the user has none so named.
                记录本身；用户没有同名技能时为 ``None``。
        """

    @abstractmethod
    async def delete_skill(
        self,
        user_id: str,
        skill_id: str,
    ) -> bool:
        """Delete an installed-skill record.

        删除一条已安装技能记录。

        Args:
            user_id (`str`):
                The user id.
                用户 id。
            skill_id (`str`):
                The record id.
                记录 id。

        Returns:
            `bool`:
                True if deleted, False if not found.
                删除成功为 True；未找到为 False。
        """

    @abstractmethod
    async def upsert_agent(
        self,
        user_id: str,
        agent_record: AgentRecord,
    ) -> str:
        """Create an agent record in the storage.

        在存储中创建（或更新）一条 agent 记录。

        Args:
            user_id (`str`):
                The user id.
                用户 id。
            agent_record (`AgentRecord`):
                The agent record.
                agent 记录。

        Returns:
            `str`:
                The agent id.
                agent id。
        """

    @abstractmethod
    async def list_agents(self, user_id: str) -> list[AgentRecord]:
        """List all agents for a given user.

        列出某用户的全部 agent。

        Args:
            user_id (`str`):
                The user id.
                用户 id。

        Returns:
            `list[AgentRecord]`:
                List of all agents for a given user.
                该用户的全部 agent 记录列表。
        """

    @abstractmethod
    async def get_agent(
        self,
        user_id: str,
        agent_id: str,
    ) -> AgentRecord | None:
        """Fetch a single agent record by id.

        按 id 读取单条 agent 记录。

        Args:
            user_id (`str`): The owner user id. 归属用户 id。
            agent_id (`str`): The agent id. agent id。

        Returns:
            `AgentRecord | None`: The record, or ``None`` if not found.
                记录本身；未找到时为 ``None``。
        """

    @abstractmethod
    async def delete_agent(self, user_id: str, agent_id: str) -> bool:
        """Delete an agent record.

        删除一条 agent 记录（实现会级联删除其会话）。

        Args:
            user_id (`str`):
                The user id.
                用户 id。
            agent_id (`str`):
                The agent id.
                agent id。

        Returns:
            `bool`:
                True if deleted, False if not found.
                删除成功为 True；未找到为 False。
        """

    @abstractmethod
    async def upsert_session(
        self,
        user_id: str,
        agent_id: str,
        config: SessionConfig,
        state: AgentState | None = None,
        session_id: str | None = None,
        origin: SessionOrigin | None = None,
        source: str | None = None,
        source_schedule_id: str | None = None,
        source_chat_id: str | None = None,
        source_chat_name: str | None = None,
        source_channel_id: str | None = None,
    ) -> SessionRecord:
        """Create or update a session for a (user, agent) pair.

        为 (用户, agent) 组合创建或更新一个会话。

        Args:
            user_id (`str`): The owner user id. 归属用户 id。
            agent_id (`str`): The agent id. agent id。
            config (`SessionConfig`): Immutable session configuration
                (model, workspace). Required on create; passed unchanged on
                state-only updates.
                不可变的会话配置（模型、工作区）。新建时必填；
                仅更新状态时原样传入即可。
            state (`AgentState | None`, optional): Runtime state to persist.
                Defaults to a fresh ``AgentState()`` when ``None``.
                要持久化的运行时状态。``None`` 时默认新建 ``AgentState()``。
            session_id (`str | None`, optional): If provided, update the
                existing session with this id. If ``None``, create a new
                session.
                提供时更新该 id 的既有会话；``None`` 则新建会话。
            origin (`SessionOrigin | None`, optional): How the session came
                to exist — a :class:`ScheduleOrigin` also indexes it under
                its schedule. Defaults to :class:`UserOrigin`.
                会话的来源——:class:`ScheduleOrigin` 还会把会话登记到
                对应定时计划的索引下。默认 :class:`UserOrigin`。
            source / source_schedule_id / source_chat_id /
                source_chat_name / source_channel_id: **Deprecated** —
                the flat shape ``origin`` replaced. Passing any of them
                still builds the matching origin, so callers written
                against the old signature keep working.
                **已废弃**——被 ``origin`` 取代的扁平参数形态。传入
                任意一个仍会构造出对应的 origin，旧签名的调用方
                无需改动即可继续工作。

        Returns:
            `SessionRecord`: The created or updated record.
                创建或更新后的记录。
        """

    @abstractmethod
    async def set_session_team_id(
        self,
        user_id: str,
        session_id: str,
        team_id: str | None,
    ) -> None:
        """Set or clear ``team_id`` on an existing session record.

        设置或清除既有会话记录上的 ``team_id``。

        Bypasses :meth:`upsert_session` because that method does not
        write ``team_id``. Used by team operations (create/dissolve/
        leave) to keep the leader/worker → team relationship consistent.
        Idempotent: a no-op if the session does not exist or already
        holds the given value.

        绕开 :meth:`upsert_session`，因为那个方法不写 ``team_id``。
        供团队操作（创建/解散/退出）使用，保持 leader/worker → 团队
        关系的一致性。幂等：会话不存在或已是给定值时为空操作。

        Args:
            user_id (`str`):
                The owner user id.
                归属用户 id。
            session_id (`str`):
                The session whose ``team_id`` should be updated.
                要更新 ``team_id`` 的会话。
            team_id (`str | None`):
                The new value. ``None`` detaches the session from any
                team.
                新值。``None`` 表示把会话从团队中脱离。
        """

    @abstractmethod
    async def update_session_state(
        self,
        user_id: str,
        agent_id: str,
        session_id: str,
        state: AgentState,
    ) -> None:
        """Update only the mutable state of an existing session.

        只更新既有会话的可变状态（不动配置）。

        Convenience method for the hot path (post-chat-turn persistence).
        Raises ``KeyError`` if the session does not exist.

        热路径（每轮对话结束后的持久化）的便捷方法。
        会话不存在时抛 ``KeyError``。

        Args:
            user_id (`str`): The owner user id. 归属用户 id。
            agent_id (`str`): The agent id. agent id。
            session_id (`str`): The session id. 会话 id。
            state (`AgentState`): The new agent state to persist.
                要持久化的新 agent 状态。
        """

    @abstractmethod
    async def list_sessions(
        self,
        user_id: str,
        agent_id: str,
    ) -> list[SessionRecord]:
        """List all sessions for a given user and agent entity.

        列出某 (用户, agent) 组合的全部会话。

        Args:
            user_id (`str`): The user id. 用户 id。
            agent_id (`str`): The agent id. agent id。

        Returns:
            `list[SessionRecord]`: List of all sessions for the (user, agent).
                该 (用户, agent) 的全部会话记录列表。
        """

    async def list_sessions_page(
        self,
        user_id: str,
        agent_id: str,
        *,
        limit: int | None = None,
        offset: int = 0,
    ) -> tuple[list[SessionListItem], int]:
        """Return read-only summaries and the total matching count.

        返回只读的会话摘要列表及匹配总数（分页）。

        Omit ``limit`` to return every remaining session. Existing storage
        backends inherit this fallback; SQL projects and pages in the DB.
        Complete records remain available through ``list_sessions``.

        省略 ``limit`` 则返回剩余全部会话。既有存储后端继承这个
        兜底实现（内存排序 + 切片）；SQL 后端在数据库内投影和分页。
        完整记录仍可通过 ``list_sessions`` 获取。
        """
        if offset < 0 or (limit is not None and limit < 1):
            raise ValueError("offset must be >= 0 and limit must be >= 1")
        records = await self.list_sessions(user_id, agent_id)
        records = sorted(
            records,
            key=lambda record: (record.created_at, record.id),
            reverse=True,
        )
        end = None if limit is None else offset + limit
        return (
            [
                SessionListItem.from_record(record)
                for record in records[offset:end]
            ],
            len(records),
        )

    @abstractmethod
    async def delete_session(
        self,
        user_id: str,
        agent_id: str,
        session_id: str,
    ) -> bool:
        """Delete a session.

        删除一个会话。

        Args:
            user_id (`str`): The user id. 用户 id。
            agent_id (`str`): The agent id. agent id。
            session_id (`str`): The session id. 会话 id。

        Returns:
            `bool`: True if deleted, False if not found.
                删除成功为 True；未找到为 False。
        """

    @abstractmethod
    async def get_session(
        self,
        user_id: str,
        agent_id: str,
        session_id: str,
    ) -> SessionRecord | None:
        """Fetch a single session record by id.

        按 id 获取单个会话记录。

        Args:
            user_id (`str`): The owner user id. 归属用户 id。
            agent_id (`str`): The agent id. agent id。
            session_id (`str`): The session id. 会话 id。

        Returns:
            `SessionRecord | None`: The record, or ``None`` if not found.
                对应记录；未找到返回 ``None``。
        """

    @abstractmethod
    async def list_sessions_by_schedule(
        self,
        user_id: str,
        schedule_id: str,
    ) -> list[SessionRecord]:
        """Return all sessions created by a given schedule.

        返回由某个定时任务（schedule）创建的全部会话。

        Args:
            user_id (`str`): The owner user id. 归属用户 id。
            schedule_id (`str`): The schedule id. 定时任务 id。

        Returns:
            `list[SessionRecord]`: Sessions triggered by this schedule,
            ordered by creation time (newest first).
                该定时任务触发的会话，按创建时间排序（最新在前）。
        """

    @abstractmethod
    async def list_sessions_by_channel(
        self,
        user_id: str,
        channel_id: str,
    ) -> list[SessionRecord]:
        """Return all sessions derived from a given channel.

        返回由某个渠道（channel）派生的全部会话。

        Args:
            user_id (`str`): The owner user id. 归属用户 id。
            channel_id (`str`): The channel id. 渠道 id。

        Returns:
            `list[SessionRecord]`: Sessions the channel spawned, ordered
            by creation time (newest first).
                该渠道产生的会话，按创建时间排序（最新在前）。
        """

    @abstractmethod
    async def upsert_schedule(
        self,
        user_id: str,
        record: ScheduleRecord,
    ) -> str:
        """Persist a cron task record and register it in the user's index.

        持久化一条定时任务（cron）记录，并登记到该用户的索引中。

        Args:
            user_id (`str`): The owner user id. 归属用户 id。
            record (`ScheduleRecord`): The fully-populated record to store.
                要存储的、字段已填好的记录。

        Returns:
            `str`: The id of the stored record. 已存储记录的 id。
        """

    @abstractmethod
    async def get_schedule(
        self,
        user_id: str,
        schedule_id: str,
    ) -> ScheduleRecord | None:
        """Fetch a single cron task record by id.

        按 id 获取单条定时任务记录。

        Args:
            user_id (`str`): The owner user id. 归属用户 id。
            schedule_id (`str`): The task id. 任务 id。

        Returns:
            `ScheduleRecord | None`: The record, or ``None`` if not found.
                对应记录；未找到返回 ``None``。
        """

    @abstractmethod
    async def list_schedules(
        self,
        user_id: str,
    ) -> list[ScheduleRecord]:
        """Return all cron task records belonging to the given user.

        返回属于指定用户的全部定时任务记录。

        Args:
            user_id (`str`): The owner user id. 归属用户 id。

        Returns:
            `list[ScheduleRecord]`: All cron task records for the user.
                该用户的全部定时任务记录。
        """

    @abstractmethod
    async def delete_schedule(
        self,
        user_id: str,
        schedule_id: str,
    ) -> bool:
        """Delete a cron task record and remove it from the user's index.

        删除一条定时任务记录，并从该用户的索引中移除。

        Args:
            user_id (`str`): The owner user id. 归属用户 id。
            schedule_id (`str`): The id of the task to delete.
                要删除的任务 id。

        Returns:
            `bool`: ``True`` if deleted, ``False`` if not found.
                删除成功为 ``True``；未找到为 ``False``。
        """

    @abstractmethod
    async def list_all_schedules(self) -> list[ScheduleRecord]:
        """Return every schedule record across all users.

        返回所有用户的全部定时任务记录（跨用户全量查询）。

        Used on startup to restore the in-memory scheduler from persisted
        state.  Normal per-user listing should use :meth:`list_schedules`.

        启动时用于从持久化状态恢复内存调度器。普通的按用户列举
        应使用 :meth:`list_schedules`。

        Returns:
            `list[ScheduleRecord]`: All schedule records in the store.
                存储中的全部定时任务记录。
        """

    # ------------------------------------------------------------------
    # Channel persistence
    # 渠道（channel）持久化
    #
    # Optional capability. Note it is orthogonal to the message bus:
    # running channels across several nodes needs a *distributed bus*,
    # but the storage backend is a separate injection — SQL storage
    # with a Redis bus is the normal production shape. A backend that
    # does not implement these inherits the NotImplementedError default.
    #
    # 可选能力。注意它与消息总线正交：跨多节点运行渠道需要*分布式
    # 总线*，但存储后端是独立注入的——SQL 存储 + Redis 总线是典型的
    # 生产形态。未实现这些方法的后端会继承 NotImplementedError 默认实现。
    # ------------------------------------------------------------------

    async def upsert_channel(
        self,
        record: ChannelRecord,
        platform_bot_id: str,
    ) -> str:
        """Persist a channel record and refresh its indexes.

        持久化一条渠道记录并刷新其索引。

        ``record.id`` is a globally unique UUID, so the record lives at a
        single global key; ``record.user_id`` drives the per-user index
        and ``platform_bot_id`` (extracted from credentials by the
        caller) drives the uniqueness index.

        ``record.id`` 是全局唯一的 UUID，因此记录存放在单一全局 key 下；
        ``record.user_id`` 驱动按用户的索引，``platform_bot_id``（由调用方
        从凭证中提取）驱动唯一性（去重）索引。

        Args:
            record (`ChannelRecord`): The channel record to store.
                要存储的渠道记录。
            platform_bot_id (`str`): The platform-side bot identifier,
                used to maintain the dedup index.
                平台侧的机器人标识，用于维护去重索引。

        Returns:
            `str`: The id of the stored record. 已存储记录的 id。
        """
        raise NotImplementedError(
            "This storage backend has no channel support.",
        )

    async def get_channel(
        self,
        channel_id: str,
    ) -> ChannelRecord | None:
        """Fetch a channel record by its global id.

        按全局 id 获取渠道记录。

        This is the primary lookup, used both by the management API and
        by the channel runtime (which only has a channel_id in hand).

        这是主查询入口：管理 API 和渠道运行时（手里只有 channel_id）
        都通过它查询。

        Args:
            channel_id (`str`): The channel id. 渠道 id。

        Returns:
            `ChannelRecord | None`: The record, or ``None`` if not found.
                对应记录；未找到返回 ``None``。
        """
        raise NotImplementedError(
            "This storage backend has no channel support.",
        )

    async def list_channels(
        self,
        user_id: str,
    ) -> list[ChannelRecord]:
        """Return all channel records owned by the given user.

        返回指定用户拥有的全部渠道记录。

        Args:
            user_id (`str`): The owner user id. 归属用户 id。

        Returns:
            `list[ChannelRecord]`: All channel records for the user.
                该用户的全部渠道记录。
        """
        raise NotImplementedError(
            "This storage backend has no channel support.",
        )

    async def list_all_channels(self) -> list[ChannelRecord]:
        """Return every channel record across all users.

        返回所有用户的全部渠道记录（跨用户全量查询）。

        Used on startup / reconcile to restore channel instances.

        启动 / 对账（reconcile）时用于恢复渠道实例。

        Returns:
            `list[ChannelRecord]`: All channel records in the store.
                存储中的全部渠道记录。
        """
        raise NotImplementedError(
            "This storage backend has no channel support.",
        )

    async def delete_channel(
        self,
        channel_id: str,
        platform_bot_id: str,
    ) -> bool:
        """Delete a channel record and remove it from all indexes.

        删除一条渠道记录，并从所有索引中移除。

        Args:
            channel_id (`str`): The id of the channel to delete.
                要删除的渠道 id。
            platform_bot_id (`str`): The bot identifier (re-extracted
                from credentials by the caller) so the dedup index entry
                can be removed.
                机器人标识（由调用方从凭证中重新提取），以便移除
                去重索引中的对应条目。

        Returns:
            `bool`: ``True`` if deleted, ``False`` if not found.
                删除成功为 ``True``；未找到为 ``False``。
        """
        raise NotImplementedError(
            "This storage backend has no channel support.",
        )

    async def get_channel_id_by_platform_bot_id(
        self,
        platform_bot_id: str,
    ) -> str | None:
        """Return the channel id currently bound to a platform bot, if any.

        返回当前绑定到某个平台机器人的渠道 id（若有）。

        Used for uniqueness validation — no two channels may share the
        same platform_bot_id.

        用于唯一性校验——不允许两个渠道共用同一个 platform_bot_id。

        Args:
            platform_bot_id (`str`): The platform-side bot identifier.
                平台侧的机器人标识。

        Returns:
            `str | None`: The bound channel id, or ``None``.
                绑定的渠道 id；无绑定返回 ``None``。
        """
        raise NotImplementedError(
            "This storage backend has no channel support.",
        )

    # ------------------------------------------------------------------
    # Message persistence
    # 消息持久化
    # ------------------------------------------------------------------

    @abstractmethod
    async def upsert_message(
        self,
        user_id: str,
        session_id: str,
        msg: Msg,
    ) -> None:
        """Persist a message to the session's message list.

        将一条消息持久化到会话的消息列表中。

        If a message in the list has the same ``id`` as *msg*, it is replaced
        in place. Otherwise, *msg* is appended as a new entry.

        若列表中已有与 *msg* 相同 ``id`` 的消息，则原地替换；
        否则将 *msg* 作为新条目追加到末尾。

        Args:
            user_id (`str`): The owner user id. 归属用户 id。
            session_id (`str`): The session id. 会话 id。
            msg (`Msg`): The message to persist. 要持久化的消息。
        """

    @abstractmethod
    async def delete_message(
        self,
        user_id: str,
        session_id: str,
        message_id: str,
    ) -> bool:
        """Delete one message from a session.

        从会话中删除一条消息。

        Args:
            user_id (`str`): The owner user id. 归属用户 id。
            session_id (`str`): The session id. 会话 id。
            message_id (`str`): The message id to delete. 要删除的消息 id。

        Returns:
            `bool`: Whether a matching message was deleted.
                是否删除了匹配的消息。
        """

    @abstractmethod
    async def get_message(
        self,
        user_id: str,
        session_id: str,
        message_id: str,
    ) -> Msg | None:
        """Fetch a single message by id from the session's message list.

        从会话的消息列表中按 id 获取单条消息。

        Args:
            user_id (`str`): The owner user id. 归属用户 id。
            session_id (`str`): The session id. 会话 id。
            message_id (`str`): The message id to look up. 要查询的消息 id。

        Returns:
            `Msg | None`: The message, or ``None`` if not found.
                对应消息；未找到返回 ``None``。
        """

    @abstractmethod
    async def list_messages(
        self,
        user_id: str,
        session_id: str,
        limit: int = 50,
        before: str | None = None,
        **kwargs: Any,
    ) -> tuple[list[Msg], bool]:
        """Return the most recent messages for a session with
        cursor-based pagination.

        以游标分页方式返回会话的最近消息。

        Args:
            user_id (`str`): The owner user id. 归属用户 id。
            session_id (`str`): The session id. 会话 id。
            limit (`int`, optional): Maximum number of messages to
                return. Defaults to 50.
                最多返回的消息条数。默认 50。
            before (`str | None`, optional): A message ID used as the
                cursor. When provided, returns messages created before
                this message. Omit to get the latest page.
                用作游标的消息 ID。提供时返回该消息之前创建的消息；
                省略则获取最新一页。
            **kwargs: Reserved for backward compatibility. Passing
                ``offset`` will emit a ``DeprecationWarning`` and be
                ignored.
                为向后兼容保留。传入 ``offset`` 会发出
                ``DeprecationWarning`` 并被忽略。

        Returns:
            `tuple[list[Msg], bool]`: A tuple of (messages in
            chronological order, has_more). ``has_more`` is ``True``
            when older messages exist before the returned page.
                （按时间顺序排列的消息列表, has_more）二元组。
                当返回页之前还存在更早的消息时 ``has_more`` 为 ``True``。
        """

    # ------------------------------------------------------------------
    # SOP persistence
    # SOP（标准作业流程）持久化
    # ------------------------------------------------------------------

    async def upsert_sop(self, user_id: str, record: SOPRecord) -> SOPRecord:
        """Create or overwrite a procedure.

        创建或覆盖一个流程（SOP）。

        Args:
            user_id (`str`):
                The owner user id. 归属用户 id。
            record (`SOPRecord`):
                The procedure to store. 要存储的流程记录。

        Returns:
            `SOPRecord`:
                The stored record, with its timestamps refreshed.
                已存储的记录，时间戳已刷新。
        """
        raise NotImplementedError

    async def get_sop(self, user_id: str, sop_id: str) -> SOPRecord | None:
        """Fetch one procedure; owner-scoped.

        获取一个流程；按归属用户限定范围。

        Args:
            user_id (`str`):
                The owner user id. 归属用户 id。
            sop_id (`str`):
                The procedure id. 流程 id。

        Returns:
            `SOPRecord | None`:
                The record, or ``None`` if the user has no such one.
                对应记录；该用户名下没有此流程时返回 ``None``。
        """
        raise NotImplementedError

    async def list_sops(self, user_id: str) -> list[SOPRecord]:
        """List the user's procedures.

        列出该用户的全部流程。

        Args:
            user_id (`str`):
                The owner user id. 归属用户 id。

        Returns:
            `list[SOPRecord]`:
                Every procedure the user owns. 该用户拥有的全部流程。
        """
        raise NotImplementedError

    async def delete_sop(self, user_id: str, sop_id: str) -> bool:
        """Delete a procedure, every run of it, and their conversations.

        删除一个流程、它的所有运行记录，以及这些运行对应的会话。

        Args:
            user_id (`str`):
                The owner user id. 归属用户 id。
            sop_id (`str`):
                The procedure id. 流程 id。

        Returns:
            `bool`:
                Whether there was one to delete. 是否存在可删除的记录。
        """
        raise NotImplementedError

    async def upsert_sop_run(
        self,
        user_id: str,
        record: SOPRunRecord,
    ) -> SOPRunRecord:
        """Create or overwrite a run.

        创建或覆盖一条运行记录（run）。

        Args:
            user_id (`str`):
                The owner user id. 归属用户 id。
            record (`SOPRunRecord`):
                The run to store. 要存储的运行记录。

        Returns:
            `SOPRunRecord`:
                The stored record, with its timestamps refreshed.
                已存储的记录，时间戳已刷新。
        """
        raise NotImplementedError

    async def get_sop_run(
        self,
        user_id: str,
        sop_run_id: str,
    ) -> SOPRunRecord | None:
        """Fetch one run; owner-scoped.

        获取一条运行记录；按归属用户限定范围。

        Args:
            user_id (`str`):
                The owner user id. 归属用户 id。
            sop_run_id (`str`):
                The run id. 运行记录 id。

        Returns:
            `SOPRunRecord | None`:
                The record, or ``None`` if the user has no such one.
                对应记录；该用户名下没有此运行时返回 ``None``。
        """
        raise NotImplementedError

    async def list_sop_runs(
        self,
        user_id: str,
        sop_id: str | None = None,
        phase: SOPPhase | None = None,
    ) -> list[SOPRunRecord]:
        """List the user's runs, newest first.

        列出该用户的运行记录，最新在前。

        Args:
            user_id (`str`):
                The owner user id. 归属用户 id。
            sop_id (`str | None`, optional):
                Only runs of this procedure. ``None`` means all of them.
                仅返回该流程的运行记录。``None`` 表示不限流程。
            phase (`SOPPhase | None`, optional):
                Only runs in this phase. ``None`` means all of them.
                仅返回处于该阶段的运行记录。``None`` 表示不限阶段。

        Returns:
            `list[SOPRunRecord]`:
                The matching runs. 匹配的运行记录列表。
        """
        raise NotImplementedError

    async def update_sop_run(
        self,
        user_id: str,
        sop_run_id: str,
        state: SOPRunState,
        sessions: dict[str, str] | None = None,
    ) -> None:
        """Update a run's state (and sessions), leaving its definition.

        更新运行记录的状态（及关联会话），不改动其定义部分。

        Args:
            user_id (`str`):
                The owner user id. 归属用户 id。
            sop_run_id (`str`):
                The run id. 运行记录 id。
            state (`SOPRunState`):
                How the run is going now. 运行当前的进展状态。
            sessions (`dict[str, str] | None`, optional):
                The run's conversations. ``None`` leaves them as is.
                该运行关联的会话。``None`` 表示保持原样。

        Raises:
            `KeyError`:
                If the user has no such run. 该用户名下没有此运行时抛出。
        """
        raise NotImplementedError

    async def delete_sop_run(self, user_id: str, sop_run_id: str) -> bool:
        """Delete one run and the conversations it opened.

        删除一条运行记录及其开启的会话。

        Args:
            user_id (`str`):
                The owner user id. 归属用户 id。
            sop_run_id (`str`):
                The run id. 运行记录 id。

        Returns:
            `bool`:
                Whether there was one to delete. 是否存在可删除的记录。
        """
        raise NotImplementedError

    # ------------------------------------------------------------------
    # Team persistence
    # 团队（team）持久化
    # ------------------------------------------------------------------

    @abstractmethod
    async def upsert_team(
        self,
        user_id: str,
        record: TeamRecord,
    ) -> TeamRecord:
        """Create or update a team record.

        创建或更新一条团队记录。

        Args:
            user_id (`str`): The owner user id. 归属用户 id。
            record (`TeamRecord`): The team record to persist. The record's
                ``id`` is used as the primary key; if a record with the same
                id already exists it is overwritten.
                要持久化的团队记录。以记录的 ``id`` 作为主键；
                若同 id 记录已存在则覆盖。

        Returns:
            `TeamRecord`: The stored record (with ``updated_at`` refreshed).
                已存储的记录（``updated_at`` 已刷新）。
        """

    @abstractmethod
    async def get_team(
        self,
        user_id: str,
        team_id: str,
    ) -> TeamRecord | None:
        """Fetch a single team record by id.

        按 id 获取单条团队记录。

        Args:
            user_id (`str`): The owner user id. 归属用户 id。
            team_id (`str`): The team id. 团队 id。

        Returns:
            `TeamRecord | None`: The record, or ``None`` if not found.
                对应记录；未找到返回 ``None``。
        """

    @abstractmethod
    async def list_teams(self, user_id: str) -> list[TeamRecord]:
        """List all teams owned by a given user.

        列出指定用户拥有的全部团队。

        Args:
            user_id (`str`): The user id. 用户 id。

        Returns:
            `list[TeamRecord]`: All team records belonging to the user.
                属于该用户的全部团队记录。
        """

    @abstractmethod
    async def delete_team(self, user_id: str, team_id: str) -> bool:
        """Delete a team record and cascade-clean its members by role.

        删除一条团队记录，并按成员角色级联清理其成员。

        The cascade is role-aware — the two team-membership modes
        (created vs invited, see :class:`TeamMember`) must be handled
        differently:

        级联清理是区分角色的——两种团队成员身份（created 自建 vs
        invited 受邀，见 :class:`TeamMember`）必须区别处理：

        1. For each :class:`TeamMember` in the team's roster (resolved
           via the ``ensure_team_members`` helper so legacy
           ``member_ids``-only records are migrated on first read):

           - ``role == "created"`` — call :meth:`delete_agent`
             (which cascades that worker's session). The agent record
             is fully removed because it was spawned solely for this
             team.
           - ``role == "invited"`` — call :meth:`delete_session` for
             the borrowed team-scoped session under the team owner's
             namespace only. The invited
             agent's :class:`AgentRecord` and any other sessions it
             owns survive the team's dissolution.
        2. Clear ``team_id`` on the leader session referenced by
           :attr:`TeamRecord.session_id` (``ON DELETE SET NULL`` for
           the leader's back-reference). Idempotent if the session has
           already been deleted.
        3. Delete the :class:`TeamRecord` key and the per-user team
           index entry.

        1. 对团队名册中的每个 :class:`TeamMember`（通过
           ``ensure_team_members`` 辅助函数解析，使仅有 ``member_ids``
           的旧记录在首次读取时被迁移）：

           - ``role == "created"``——调用 :meth:`delete_agent`
             （会级联删除该 worker 的会话）。该 agent 记录被完全删除，
             因为它就是专为这个团队创建的。
           - ``role == "invited"``——仅在团队归属者的命名空间下，
             对借用的团队级会话调用 :meth:`delete_session`。受邀
             agent 的 :class:`AgentRecord` 及其拥有的其他会话
             在团队解散后仍然保留。
        2. 清空 :attr:`TeamRecord.session_id` 所引用的 leader 会话上的
           ``team_id``（相当于 leader 反向引用的 ``ON DELETE SET NULL``）。
           若该会话已被删除则此操作幂等。
        3. 删除 :class:`TeamRecord` 的 key 及按用户的团队索引条目。

        Args:
            user_id (`str`):
                The owner user id. 归属用户 id。
            team_id (`str`):
                The id of the team to delete. 要删除的团队 id。

        Returns:
            `bool`:
                ``True`` if the team record existed and was deleted,
                ``False`` if not found.
                团队记录存在且已删除为 ``True``；未找到为 ``False``。
        """

    # ------------------------------------------------------------------
    # Knowledge base persistence
    # 知识库（knowledge base）持久化
    # ------------------------------------------------------------------

    @abstractmethod
    async def upsert_knowledge_base(
        self,
        user_id: str,
        record: KnowledgeBaseRecord,
    ) -> KnowledgeBaseRecord:
        """Create or update a knowledge base record.

        创建或更新一条知识库记录。

        The caller is responsible for constructing the full
        :class:`KnowledgeBaseRecord` (including ``id`` and
        ``collection_name``).  If a record with the same id already
        exists it is overwritten and ``updated_at`` refreshed.

        调用方负责构造完整的 :class:`KnowledgeBaseRecord`（包括 ``id``
        和 ``collection_name``）。若同 id 记录已存在则覆盖，并刷新
        ``updated_at``。

        Args:
            user_id (`str`):
                The owner user id. Must match ``record.user_id``.
                归属用户 id。必须与 ``record.user_id`` 一致。
            record (`KnowledgeBaseRecord`):
                The fully-populated record to persist.
                要持久化的、字段已填好的记录。

        Returns:
            `KnowledgeBaseRecord`:
                The stored record (with ``updated_at`` refreshed).
                已存储的记录（``updated_at`` 已刷新）。
        """

    @abstractmethod
    async def get_knowledge_base(
        self,
        user_id: str,
        knowledge_base_id: str,
    ) -> KnowledgeBaseRecord | None:
        """Fetch a single knowledge base record by id.

        按 id 获取单条知识库记录。

        Args:
            user_id (`str`):
                The owner user id. 归属用户 id。
            knowledge_base_id (`str`):
                The knowledge base id. 知识库 id。

        Returns:
            `KnowledgeBaseRecord | None`:
                The record, or ``None`` if not found or not owned by
                the given user.
                对应记录；未找到或不属于该用户时返回 ``None``。
        """

    @abstractmethod
    async def list_knowledge_bases(
        self,
        user_id: str,
    ) -> list[KnowledgeBaseRecord]:
        """List all knowledge base records owned by the given user.

        列出指定用户拥有的全部知识库记录。

        Args:
            user_id (`str`):
                The owner user id. 归属用户 id。

        Returns:
            `list[KnowledgeBaseRecord]`:
                All knowledge base records belonging to the user.
                属于该用户的全部知识库记录。
        """

    @abstractmethod
    async def delete_knowledge_base(
        self,
        user_id: str,
        knowledge_base_id: str,
    ) -> bool:
        """Delete a knowledge base record and remove it from the user index.

        删除一条知识库记录，并从用户索引中移除。

        Note: this only removes the metadata record; deletion of the
        underlying vector store collection is the caller's
        responsibility (typically the knowledge base manager).

        注意：这里只删除元数据记录；底层向量库 collection 的删除
        由调用方负责（通常是知识库管理器）。

        Args:
            user_id (`str`):
                The owner user id. 归属用户 id。
            knowledge_base_id (`str`):
                The id of the record to delete. 要删除的记录 id。

        Returns:
            `bool`:
                ``True`` if the record existed and was deleted,
                ``False`` if not found.
                记录存在且已删除为 ``True``；未找到为 ``False``。
        """

    # ------------------------------------------------------------------
    # Knowledge document persistence
    # 知识文档（knowledge document）持久化
    # ------------------------------------------------------------------

    @abstractmethod
    async def upsert_knowledge_document(
        self,
        user_id: str,
        record: KnowledgeDocumentRecord,
    ) -> KnowledgeDocumentRecord:
        """Create or update a knowledge document record.

        创建或更新一条知识文档记录。

        Used by the upload endpoint to register a freshly arrived
        document (``status='pending'``) and by other code paths that
        need to overwrite the full record.  Phase transitions during
        indexing should go through :meth:`update_knowledge_document_status`
        instead, which is cheaper and atomic w.r.t. the lease fields.

        上传接口用它登记刚到达的文档（``status='pending'``），其他
        需要整条覆盖记录的代码路径也用它。索引过程中的阶段流转应改用
        :meth:`update_knowledge_document_status`——更廉价，且相对
        租约（lease）字段是原子的。

        Args:
            user_id (`str`):
                The owner user id.  Must match ``record.user_id``.
                归属用户 id。必须与 ``record.user_id`` 一致。
            record (`KnowledgeDocumentRecord`):
                The fully-populated record to persist.
                要持久化的、字段已填好的记录。

        Returns:
            `KnowledgeDocumentRecord`:
                The stored record (with ``updated_at`` refreshed).
                已存储的记录（``updated_at`` 已刷新）。
        """

    @abstractmethod
    async def get_knowledge_document(
        self,
        user_id: str,
        knowledge_base_id: str,
        document_id: str,
    ) -> KnowledgeDocumentRecord | None:
        """Fetch a single knowledge document record by id.

        按 id 获取单条知识文档记录。

        Args:
            user_id (`str`):
                The owner user id. 归属用户 id。
            knowledge_base_id (`str`):
                The parent knowledge base id. 所属知识库 id。
            document_id (`str`):
                The document id. 文档 id。

        Returns:
            `KnowledgeDocumentRecord | None`:
                The record, or ``None`` if not found.
                对应记录；未找到返回 ``None``。
        """

    @abstractmethod
    async def list_knowledge_documents(
        self,
        user_id: str,
        knowledge_base_id: str,
    ) -> list[KnowledgeDocumentRecord]:
        """List all documents in a knowledge base.

        列出一个知识库中的全部文档。

        Args:
            user_id (`str`):
                The owner user id. 归属用户 id。
            knowledge_base_id (`str`):
                The parent knowledge base id. 所属知识库 id。

        Returns:
            `list[KnowledgeDocumentRecord]`:
                All document records belonging to the knowledge base,
                in arbitrary order.
                属于该知识库的全部文档记录，顺序不定。
        """

    @abstractmethod
    async def delete_knowledge_document(
        self,
        user_id: str,
        knowledge_base_id: str,
        document_id: str,
    ) -> bool:
        """Delete a knowledge document record.

        删除一条知识文档记录。

        Only removes the metadata record; cleanup of the underlying
        blob and vector store records is the caller's responsibility.

        只删除元数据记录；底层 blob 文件和向量库记录的清理由调用方负责。

        Args:
            user_id (`str`):
                The owner user id. 归属用户 id。
            knowledge_base_id (`str`):
                The parent knowledge base id. 所属知识库 id。
            document_id (`str`):
                The id of the record to delete. 要删除的记录 id。

        Returns:
            `bool`:
                ``True`` if the record existed and was deleted,
                ``False`` if not found.
                记录存在且已删除为 ``True``；未找到为 ``False``。
        """

    @abstractmethod
    async def update_knowledge_document_status(
        self,
        user_id: str,
        knowledge_base_id: str,
        document_id: str,
        status: KnowledgeDocumentStatus,
        error: str | None = None,
        chunk_count: int | None = None,
    ) -> None:
        """Update only the status-related fields of a document record.

        只更新文档记录中与状态相关的字段。

        Used by the indexing worker as it walks the lifecycle
        transitions (``parsing`` → ``chunking`` → ``indexing`` →
        ``ready`` / ``error``).  Cheaper than a full upsert and avoids
        races with concurrent lease writes by touching only the status
        / error / chunk_count fields.

        索引 worker 在生命周期流转（``parsing`` → ``chunking`` →
        ``indexing`` → ``ready`` / ``error``）时调用。比整条 upsert
        更廉价，且只触碰 status / error / chunk_count 字段，避免与
        并发的租约写入产生竞态。

        Args:
            user_id (`str`):
                The owner user id. 归属用户 id。
            knowledge_base_id (`str`):
                The parent knowledge base id. 所属知识库 id。
            document_id (`str`):
                The document being updated. 被更新的文档。
            status (`KnowledgeDocumentStatus`):
                The new lifecycle state. 新的生命周期状态。
            error (`str | None`, optional):
                Failure reason, set when ``status == 'error'``.
                Ignored otherwise.  ``None`` leaves the existing
                value unchanged.
                失败原因，在 ``status == 'error'`` 时写入，其余情况忽略。
                ``None`` 表示保留现有值不变。
            chunk_count (`int | None`, optional):
                The final chunk count, set when ``status == 'ready'``.
                ``None`` leaves the existing value unchanged.
                最终分块数，在 ``status == 'ready'`` 时写入。
                ``None`` 表示保留现有值不变。
        """

    async def retry_knowledge_document(
        self,
        user_id: str,
        knowledge_base_id: str,
        document_id: str,
    ) -> bool:
        """Atomically move an unleased error document back to pending.

        原子地把一个未持有租约的 error 文档重置回 pending。

        Match owner, KB, id, status='error', processing_node=None and
        lease_expires_at=None. Clear data.error and data.chunk_count while
        retaining identity, upload metadata and blob_uri. Return True only
        for the caller that performs the transition; return False for missing,
        held or non-error records. Never implement this as an unguarded upsert.

        匹配条件：归属用户、知识库、id、status='error'、processing_node=None
        且 lease_expires_at=None。清空 data.error 和 data.chunk_count，同时
        保留身份信息、上传元数据和 blob_uri。只有真正完成这次状态转换的
        调用方才返回 True；记录缺失、租约被持有或非 error 状态都返回 False。
        绝不能用无守护条件的 upsert 来实现本方法。

        Set retry_started_at in the same write and retain it through
        subsequent status changes to guard against late redeliveries.

        在同一次写入中设置 retry_started_at，并在后续状态变化中保留它，
        以防范迟到的重复投递。

        The default raises NotImplementedError so third-party backends remain
        instantiable without silently providing a non-atomic implementation.

        默认实现抛出 NotImplementedError，让第三方后端仍可实例化，
        而不会悄悄提供一个非原子的实现。
        """
        raise NotImplementedError("Atomic document retry is not supported")

    @abstractmethod
    async def acquire_knowledge_document_lease(
        self,
        user_id: str,
        knowledge_base_id: str,
        document_id: str,
        processing_node: str,
        lease_ttl: timedelta,
        now: datetime | None = None,
    ) -> bool:
        """Compare-and-swap acquisition of the document processing lease.

        以 CAS（比较并交换）方式获取文档处理租约。

        Reject terminal records with a retry_started_at timestamp in
        the same atomic operation. Untagged uploads retain their behavior.

        在同一原子操作中拒绝带有 retry_started_at 时间戳的终态记录。
        未打标记的上传保持原有行为。

        Succeeds only if no other worker currently holds a live lease —
        i.e. ``processing_node`` is unset or ``lease_expires_at`` is in
        the past relative to ``now``.  On success the record's
        ``processing_node`` and ``data.lease_expires_at`` fields are
        updated.  The CAS is what makes the sweeper safe to run on
        multiple nodes at once: even if two sweepers redispatch the
        same document, only one worker can acquire its lease.

        仅当没有其他 worker 持有有效租约时才成功——即 ``processing_node``
        未设置，或 ``lease_expires_at`` 相对 ``now`` 已过期。成功后更新
        记录的 ``processing_node`` 和 ``data.lease_expires_at`` 字段。
        正是这个 CAS 使清扫器（sweeper）可以安全地在多节点同时运行：
        即使两个清扫器重新派发了同一文档，也只有一个 worker 能拿到租约。

        Args:
            user_id (`str`):
                The owner user id. 归属用户 id。
            knowledge_base_id (`str`):
                The parent knowledge base id. 所属知识库 id。
            document_id (`str`):
                The document whose lease is being acquired.
                要获取租约的文档。
            processing_node (`str`):
                Stable identifier of the calling worker (e.g.
                ``hostname:pid:uuid``).  Persisted as
                ``processing_node`` on success.
                调用方 worker 的稳定标识（如 ``hostname:pid:uuid``）。
                成功时持久化为 ``processing_node``。
            lease_ttl (`timedelta`):
                How long the lease should live from ``now``.
                租约从 ``now`` 起的存活时长。
            now (`datetime | None`, optional):
                Reference time for the comparison.  Defaults to
                ``datetime.now()``.  Injectable for testing.
                比较用的参考时间。默认 ``datetime.now()``。可注入以便测试。

        Returns:
            `bool`:
                ``True`` when the lease was acquired by this caller,
                ``False`` when another worker already holds it.
                本调用方成功获取租约为 ``True``；已被其他 worker
                持有为 ``False``。
        """

    @abstractmethod
    async def renew_knowledge_document_lease(
        self,
        user_id: str,
        knowledge_base_id: str,
        document_id: str,
        processing_node: str,
        lease_ttl: timedelta,
        now: datetime | None = None,
    ) -> bool:
        """Extend an existing lease this worker already holds.

        续期本 worker 已持有的租约。

        Required for long-running parses that exceed ``lease_ttl`` —
        the worker calls this periodically so the sweeper does not
        mistake it for a crash.  Updates ``lease_expires_at`` to
        ``now + lease_ttl`` only when ``processing_node`` matches the
        caller; otherwise returns ``False`` so the worker can abandon
        cleanly (its lease was stolen).

        超过 ``lease_ttl`` 的长耗时解析必须调用它——worker 周期性续租，
        以免被清扫器误判为崩溃。仅当 ``processing_node`` 与调用方匹配时
        才把 ``lease_expires_at`` 更新为 ``now + lease_ttl``；否则返回
        ``False``，让 worker 干净地放弃（它的租约已被抢走）。

        Args:
            user_id (`str`):
                The owner user id. 归属用户 id。
            knowledge_base_id (`str`):
                The parent knowledge base id. 所属知识库 id。
            document_id (`str`):
                The document being renewed. 被续租的文档。
            processing_node (`str`):
                The caller's processing node id; must match the
                record's current ``processing_node`` for renewal to
                succeed.
                调用方的处理节点 id；必须与记录当前的
                ``processing_node`` 一致才能续租成功。
            lease_ttl (`timedelta`):
                The new lease duration relative to ``now``.
                相对 ``now`` 的新租约时长。
            now (`datetime | None`, optional):
                Reference time.  Defaults to ``datetime.now()``.
                参考时间。默认 ``datetime.now()``。

        Returns:
            `bool`:
                ``True`` when the renewal succeeded, ``False`` when
                the lease no longer belongs to the caller.
                续租成功为 ``True``；租约已不属于调用方为 ``False``。
        """

    @abstractmethod
    async def release_knowledge_document_lease(
        self,
        user_id: str,
        knowledge_base_id: str,
        document_id: str,
        processing_node: str,
    ) -> None:
        """Release the processing lease this worker holds.

        释放本 worker 持有的处理租约。

        Clears ``processing_node`` and ``data.lease_expires_at`` only
        if the current holder matches ``processing_node`` — a stolen
        lease (e.g. after sweep) is left untouched.  Idempotent: a
        no-op when the document is missing or already free.

        仅当当前持有者与 ``processing_node`` 匹配时才清空
        ``processing_node`` 和 ``data.lease_expires_at``——已被抢走的
        租约（如清扫之后）不做改动。幂等：文档缺失或租约已释放时为空操作。

        Args:
            user_id (`str`):
                The owner user id. 归属用户 id。
            knowledge_base_id (`str`):
                The parent knowledge base id. 所属知识库 id。
            document_id (`str`):
                The document whose lease is being released.
                要释放租约的文档。
            processing_node (`str`):
                The caller's processing node id; must match the
                record's current holder.
                调用方的处理节点 id；必须与记录当前的持有者一致。
        """

    @abstractmethod
    async def list_knowledge_documents_with_expired_lease(
        self,
        now: datetime | None = None,
    ) -> list[KnowledgeDocumentRecord]:
        """Return non-terminal documents whose lease has expired.

        返回租约已过期的非终态文档。

        Scans every user / knowledge base — used by the sweeper, not
        by user-facing endpoints.  A document is "expired" when
        ``data.status`` is not terminal (``ready`` / ``error``),
        ``processing_node`` is set, and ``data.lease_expires_at`` is
        in the past.  Implementations are free to skip records that
        match no work and return an unspecified order.

        扫描所有用户 / 知识库——供清扫器使用，而非面向用户的接口。
        文档"过期"的判定：``data.status`` 非终态（``ready`` / ``error``）、
        ``processing_node`` 已设置、且 ``data.lease_expires_at`` 已过去。
        实现可以跳过无工作可做的记录，返回顺序不限。

        Args:
            now (`datetime | None`, optional):
                Reference time.  Defaults to ``datetime.now()``.
                参考时间。默认 ``datetime.now()``。

        Returns:
            `list[KnowledgeDocumentRecord]`:
                Documents to redispatch. 需要重新派发的文档。
        """

    @abstractmethod
    async def list_knowledge_documents_pending_since(
        self,
        threshold: datetime,
    ) -> list[KnowledgeDocumentRecord]:
        """Return documents stuck in ``pending`` older than ``threshold``.

        返回卡在 ``pending`` 状态且早于 ``threshold`` 的文档。

        Catches the corner case where the upload endpoint persisted a
        record but the dispatcher (or the process holding it) died
        before any worker picked the document up — a crashed lease
        sweep would miss it because no lease was ever written.

        覆盖这样的边角情况：上传接口已持久化记录，但派发器（或持有
        它的进程）在任何 worker 领取文档之前就挂了——崩溃租约清扫
        会漏掉它，因为从未写入过租约。

        Args:
            threshold (`datetime`):
                Cut-off for retry_started_at, or created_at for uploads.
                截止时间：对比重试记录用 retry_started_at，
                对上传记录用 created_at。

        Returns:
            `list[KnowledgeDocumentRecord]`:
                Orphan ``pending`` documents to redispatch.
                需要重新派发的孤儿 ``pending`` 文档。
        """

    # ------------------------------------------------------------------
    # Voice profile persistence
    # 语音配置（voice profile）持久化
    # ------------------------------------------------------------------

    @abstractmethod
    async def upsert_voice_profile(
        self,
        user_id: str,
        record: VoiceProfileRecord,
    ) -> str:
        """Create or update a voice profile record.

        创建或更新一条语音配置记录。

        Args:
            user_id (`str`):
                The owner user id. 归属用户 id。
            record (`VoiceProfileRecord`):
                The voice profile record to persist.
                要持久化的语音配置记录。

        Returns:
            `str`:
                The id of the stored voice profile.
                已存储语音配置的 id。
        """

    @abstractmethod
    async def get_voice_profile(
        self,
        user_id: str,
        profile_id: str,
    ) -> VoiceProfileRecord | None:
        """Fetch a single voice profile record by id.

        按 id 获取单条语音配置记录。

        Args:
            user_id (`str`):
                The owner user id. 归属用户 id。
            profile_id (`str`):
                The voice profile id. 语音配置 id。

        Returns:
            `VoiceProfileRecord | None`:
                The record, or ``None`` if not found.
                对应记录；未找到返回 ``None``。
        """

    @abstractmethod
    async def list_voice_profiles(
        self,
        user_id: str,
    ) -> list[VoiceProfileRecord]:
        """List all voice profiles for a given user.

        列出指定用户的全部语音配置。

        Args:
            user_id (`str`):
                The owner user id. 归属用户 id。

        Returns:
            `list[VoiceProfileRecord]`:
                All voice profile records for the user.
                该用户的全部语音配置记录。
        """

    @abstractmethod
    async def delete_voice_profile(
        self,
        user_id: str,
        profile_id: str,
    ) -> bool:
        """Delete a voice profile record.

        删除一条语音配置记录。

        Args:
            user_id (`str`):
                The owner user id. 归属用户 id。
            profile_id (`str`):
                The voice profile id. 语音配置 id。

        Returns:
            `bool`:
                ``True`` if deleted, ``False`` if not found.
                删除成功为 ``True``；未找到为 ``False``。
        """
