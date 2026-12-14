# -*- coding: utf-8 -*-
# pylint: disable=too-many-public-methods
"""The Redis storage implementation.

Redis 存储实现：把全部业务记录（会话/agent/凭证/消息历史等）持久化到 Redis。

设计要点（Java 类比：一套用 Redis 当主库的 DAO 实现）：
- 每条记录一个 String key，value 是 Pydantic 模型序列化的 JSON
  （≈ 一行数据序列化成一个 JSON 字符串存一个 key）；
- "列表查询"靠 Set 索引 key 存所有 id（≈ 二级索引表）；
- 消息历史用 List（有序追加）+ 配套 id 索引；
- 并发写用 WATCH/MULTI 乐观锁（≈ CAS 重试），而非分布式锁；
- 可选滑动 TTL：每次写都重置过期时间（注意是重置不是累加）。
"""

import asyncio
import warnings
from datetime import datetime, timedelta
from typing import Any, TYPE_CHECKING, Self

from pydantic import BaseModel

from ._base import StorageBase
from ._model._session import _origin_kwargs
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
    ChannelOrigin,
    ScheduleOrigin,
    SessionOrigin,
    SkillRecord,
    SOPRecord,
    SOPRunRecord,
    TeamRecord,
    VoiceProfileRecord,
)
from ._utils import _dump_with_secrets
from ...credential import CredentialBase
from ...message import Msg
from ...sop import SOPPhase, SOPRunState
from ...state import AgentState

if TYPE_CHECKING:
    from redis.asyncio import ConnectionPool, Redis
else:
    ConnectionPool = Any
    Redis = Any


def _watch_error() -> type[BaseException]:
    """Return the ``WatchError`` class from ``redis.exceptions``.

    Lazy-imported so ``redis`` stays an optional dependency at module
    load time — same trick the storage class uses in ``__aenter__``.

    返回 ``redis.exceptions.WatchError`` 类。懒导入让 redis 保持为
    可选依赖——没装 redis 包也能 import 本模块（用别的存储后端时
    不被迫装它），与 ``__aenter__`` 里的懒导入是同一招。
    """
    from redis.exceptions import WatchError

    return WatchError


class RedisStorage(StorageBase):
    """The Redis storage implementation.

    Redis 存储实现（StorageBase 的 Redis 版 DAO）。
    """

    class KeyConfig(BaseModel):
        """Key templates for all Redis keys used by :class:`RedisStorage`.

        Nested on :class:`RedisStorage` because customising key prefixes
        is meaningful only for this backend; users tweak them via
        ``RedisStorage(key_config=RedisStorage.KeyConfig(...))``.

        本存储用到的全部 Redis key 模板（≈ 表名/键名规范集中定义）。
        内嵌在 RedisStorage 里是因为自定义前缀只对这个后端有意义；
        通过 ``RedisStorage(key_config=RedisStorage.KeyConfig(...))``
        可整体换前缀（比如多套环境共用一个 Redis 时做隔离）。
        """

        # Record keys
        # 记录本体 key（String 类型，value=整条记录的 JSON）
        credential: str = (
            "agentscope:user:{user_id}:credential:{credential_id}"
        )
        agent: str = "agentscope:user:{user_id}:agent:{agent_id}"
        session: str = "agentscope:user:{user_id}:session:{session_id}"
        mcp: str = "agentscope:user:{user_id}:mcp:{mcp_id}"
        skill: str = "agentscope:user:{user_id}:skill:{skill_id}"

        # Index keys (Redis Sets — store all IDs for a given scope)
        # 索引 key（Set 类型，存某范围内全部记录 id）——"列出我的所有
        # agent"就是 SMEMBERS 这个集合再逐个 GET 记录本体。
        credential_index: str = "agentscope:user:{user_id}:credentials"
        agent_index: str = "agentscope:user:{user_id}:agents"
        mcp_index: str = "agentscope:user:{user_id}:mcps"
        skill_index: str = "agentscope:user:{user_id}:skills"

        # Name indexes (Redis Hash — name → record id). Each doubles as
        # the per-user uniqueness constraint and as the lookup for the
        # workspace relation, which joins on name rather than record id.
        # 名字索引（Hash 类型，name → 记录 id）。一石二鸟：既当
        # "同一用户下名字唯一"的唯一约束（≈ UNIQUE INDEX），又当
        # workspace 关联查询的入口（按名字 join 而不是按 id）。
        mcp_name_index: str = "agentscope:user:{user_id}:mcp_names"
        skill_name_index: str = "agentscope:user:{user_id}:skill_names"
        session_index: str = (
            "agentscope:user:{user_id}:agent:{agent_id}:sessions"
        )

        # Lookup key: maps (user_id, agent_id) → session_id
        session_lookup: str = (
            "agentscope:user:{user_id}:agent:{agent_id}:session"
        )

        # Message list key (Redis List — ordered message history per session)
        # 消息历史 key（List 类型，每会话一条有序追加的消息流水）。
        # 注意：这就是 GET /messages 查的"聊天记录存档"，与
        # SessionRecord.state.context（LLM 工作上下文）是两份数据。
        # message_index 配套存消息 id，用于游标分页定位。
        messages: str = (
            "agentscope:user:{user_id}:session:{session_id}:messages"
        )
        message_index: str = (
            "agentscope:user:{user_id}:session:{session_id}:message_ids"
        )

        schedule: str = "agentscope:user:{user_id}:schedule:{schedule_id}"
        schedule_index: str = "agentscope:user:{user_id}:schedules"
        schedule_global_index: str = "agentscope:schedules"
        schedule_session_index: str = (
            "agentscope:user:{user_id}:schedule:{schedule_id}:sessions"
        )

        # channel_id is a globally unique UUID, so the record lives at a
        # single global key. Indexes: per-user (management list),
        # all-channels (reconcile enumeration), bot-id (uniqueness /
        # dedup).
        # channel_id 是全局唯一 UUID，记录本体放单一全局 key。
        # 三个索引各司其职：按用户（管理列表）、全渠道（对账遍历）、
        # 按 bot-id（唯一性/去重——同一个机器人不能被绑两次）。
        channel: str = "agentscope:channel_record:{channel_id}"
        channel_index: str = "agentscope:user:{user_id}:channels"
        channel_all_index: str = "agentscope:channels"
        channel_botid_index: str = "agentscope:channel_botid:{platform_bot_id}"
        channel_session_index: str = (
            "agentscope:user:{user_id}:channel:{channel_id}:sessions"
        )

        sop: str = "agentscope:user:{user_id}:sop:{sop_id}"
        sop_index: str = "agentscope:user:{user_id}:sops"
        sop_run: str = "agentscope:user:{user_id}:sop_run:{sop_run_id}"
        sop_run_index: str = "agentscope:user:{user_id}:sop_runs"
        # Per-procedure run index.
        sop_run_sop_index: str = "agentscope:user:{user_id}:sop:{sop_id}:runs"

        team: str = "agentscope:user:{user_id}:team:{team_id}"
        team_index: str = "agentscope:user:{user_id}:teams"

        knowledge_base: str = (
            "agentscope:user:{user_id}:knowledge_base:{knowledge_base_id}"
        )
        knowledge_base_index: str = "agentscope:user:{user_id}:knowledge_bases"

        # Knowledge document keys
        knowledge_document: str = (
            "agentscope:user:{user_id}"
            ":knowledge_base:{knowledge_base_id}"
            ":document:{document_id}"
        )
        knowledge_document_index: str = (
            "agentscope:user:{user_id}"
            ":knowledge_base:{knowledge_base_id}:documents"
        )

        voice_profile: str = (
            "agentscope:user:{user_id}" ":voice_profile:{profile_id}"
        )
        voice_profile_index: str = "agentscope:user:{user_id}:voice_profiles"
        # Global index of every document key as ``user_id:kb_id:doc_id``;
        # used by the lease sweeper, never by per-user listing.
        # 全局文档索引，成员格式 ``user_id:kb_id:doc_id``；
        # 只给租约清扫器（后台清理任务）遍历用，不用于按用户列文档。
        knowledge_document_global_index: str = "agentscope:knowledge_documents"

    def __init__(
        self,
        host: str = "localhost",
        port: int = 6379,
        db: int = 0,
        password: str | None = None,
        connection_pool: ConnectionPool | None = None,
        key_ttl: int | None = None,
        key_config: "RedisStorage.KeyConfig | None" = None,
        **kwargs: Any,
    ) -> None:
        """Store connection parameters; the actual pool is created in
        :meth:`__aenter__`.

        只存连接参数；真正的连接池在 :meth:`__aenter__`（async with
        进入时）才创建。≈ DataSource 懒初始化。

        Args:
            host (`str`, defaults to `"localhost"`): Redis server host.
                Redis 服务器地址。
            port (`int`, defaults to `6379`): Redis server port.
                Redis 端口。
            db (`int`, defaults to `0`): Redis database index.
                Redis 库编号（SELECT n）。
            password (`str | None`, optional): Redis password if required.
                Redis 密码（需要时）。
            connection_pool (`ConnectionPool | None`, optional):
                An externally managed connection pool.  When provided the pool
                is used as-is and **not** closed by :meth:`aclose` — the
                caller retains ownership of its lifecycle.  When omitted a
                pool is created from *host*/*port*/*db*/*password* on
                :meth:`__aenter__` and closed on :meth:`aclose`.
                Extra ``**kwargs`` (e.g. ``max_connections``) are forwarded to
                the pool constructor only when the pool is created internally.
                外部管理的连接池。传入则直接用且 :meth:`aclose` 不关它
                ——生命周期归调用方（≈ Spring 注入的外部 DataSource，
                容器不负责销毁）；不传则进入上下文时自建、aclose 时自关。
                ``**kwargs``（如 ``max_connections``）只在自建池时透传。
            key_ttl (`int | None`, optional):
                Expire time in seconds for record keys. Refreshed on every
                write (sliding TTL). If `None`, keys do not expire.
                记录 key 的过期秒数。每次写都刷新（滑动 TTL，重置而非
                累加）。``None`` 表示永不过期。
            key_config (`RedisStorage.KeyConfig | None`, optional):
                Key template configuration. Defaults to
                ``RedisStorage.KeyConfig()``.
                key 模板配置，默认 ``RedisStorage.KeyConfig()``。
            **kwargs (`Any`):
                Extra keyword arguments forwarded to
                ``redis.asyncio.ConnectionPool`` when the pool is created
                internally (e.g. ``max_connections=20``, ``socket_timeout=5``).
                自建池时透传给 ``redis.asyncio.ConnectionPool`` 的额外
                参数（如 ``max_connections=20``、``socket_timeout=5``）。
        """
        self._host = host
        self._port = port
        self._db = db
        self._password = password
        self._external_pool: ConnectionPool | None = connection_pool
        self._kwargs = kwargs
        self.key_ttl = key_ttl
        self.key_config = key_config or RedisStorage.KeyConfig()

        # Populated in __aenter__; None until the context is entered.
        self._client: Redis | None = None
        self._owned_pool: ConnectionPool | None = None

    def _key(self, template: str, **kwargs: str) -> str:
        """Format a key template with the given keyword arguments.

        用关键字参数填充 key 模板（str.format）。
        """
        return template.format(**kwargs)

    async def _set_with_ttl(self, key: str, value: str) -> None:
        """SET a key with the sliding TTL in one command, if configured.

        一条 SET 命令带上滑动 TTL（配置了才带）。SET 带 EX 是原子的，
        且每次写都把 TTL 重置为 key_ttl——这正是"滑动过期"。
        """
        await self._client.set(key, value, ex=self.key_ttl)

    async def __aenter__(self) -> Self:
        """Create the connection pool and Redis client.

        If an external pool was supplied at construction time it is used
        directly and its lifecycle remains the caller's responsibility.
        Otherwise, an internal pool is created from the stored host/port/db
        parameters and will be closed by :meth:`aclose`.

        创建连接池和 Redis 客户端（async with 进入时调用）。
        构造时传了外部池就直接用、生命周期归调用方；否则按存储的
        host/port/db 参数自建池，由 :meth:`aclose` 负责关闭。
        """
        try:
            import redis.asyncio as aioredis
        except ImportError as e:
            raise ImportError(
                "The 'redis' package is required for RedisStorage. "
                "Install it with: pip install redis[async]",
            ) from e

        if self._external_pool is not None:
            pool = self._external_pool
        else:
            self._owned_pool = aioredis.ConnectionPool(
                host=self._host,
                port=self._port,
                db=self._db,
                password=self._password,
                decode_responses=True,
                **self._kwargs,
            )
            pool = self._owned_pool

        self._client = aioredis.Redis(connection_pool=pool)
        return self

    async def aclose(self) -> None:
        """Close the connection pool if it was created internally.

        Externally supplied pools are left open — the caller owns them.

        只关自建的连接池；外部传入的池不动——谁创建谁负责关闭。
        """
        if self._owned_pool is not None:
            await self._owned_pool.aclose()
            self._owned_pool = None
        self._client = None

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: Any,
    ) -> None:
        """Exit the async context manager.

        退出 async with 上下文时自动关池（≈ try-with-resources 的 close）。
        """
        await self.aclose()

    def get_client(self) -> Redis:
        """Get the underlying Redis client instance.

        获取底层 Redis 客户端实例（供需要直接发命令的调用方使用）。
        """
        return self._client

    async def _generate_credential_name(
        self,
        user_id: str,
        credential_data: CredentialBase,
    ) -> str:
        """Auto-generate a display name for a credential based on its type.

        Produces names like "OpenAI", "OpenAI (2)", "OpenAI (3)", etc.

        按凭证类型自动生成显示名："OpenAI"、"OpenAI (2)"…
        同类型重名就递增编号（≈ 文件重名自动加 (2) 的策略）。
        """
        cred_type = getattr(credential_data, "type", "")
        base_name = (
            cred_type.removesuffix("_credential").replace("_", " ").title()
        )
        if not base_name:
            base_name = "Credential"

        existing = await self.list_credentials(user_id)
        same_type_names = [
            c.data.get("name", "")
            for c in existing
            if c.data.get("type") == cred_type and c.id != credential_data.id
        ]

        if base_name not in same_type_names:
            return base_name

        idx = 2
        while f"{base_name} ({idx})" in same_type_names:
            idx += 1
        return f"{base_name} ({idx})"

    async def upsert_credential(
        self,
        user_id: str,
        credential_data: CredentialBase,
    ) -> str:
        """Create or update a credential record for the given user.

        If `credential_data.id` is set and the record already exists, the
        existing record's `data` field is updated in place (preserving
        `created_at`). If the id is set but no record exists, a new record is
        created with that id. If `credential_data.id` is ``None``, a new
        record with a generated id is always created.

        创建或更新用户凭证（upsert = INSERT ON DUPLICATE KEY UPDATE）。
        带 id 且记录已存在 → 原地更新 data（保留 created_at）；
        带 id 但记录不存在 → 用该 id 新建；id 为 None → 生成新 id 新建。

        Args:
            user_id (`str`):
                The owner user id.
                属主用户 id。
            credential_data (`CredentialBase`):
                Input data containing an optional `id` and the credential
                `data` dict.
                输入数据：可选 id + 凭证 data 字典。

        Returns:
            `str`:
                The id of the created or updated credential record.
                创建/更新后的凭证记录 id。
        """
        if not credential_data.name:
            credential_data.name = await self._generate_credential_name(
                user_id,
                credential_data,
            )

        data_dump = _dump_with_secrets(credential_data)

        if credential_data.id:
            key = self._key(
                self.key_config.credential,
                user_id=user_id,
                credential_id=credential_data.id,
            )
            raw = await self._client.get(key)
            if raw:
                record = CredentialRecord.model_validate_json(raw)
                record.data = data_dump
                record.updated_at = datetime.now()
            else:
                record = CredentialRecord(
                    id=credential_data.id,
                    user_id=user_id,
                    data=data_dump,
                )
        else:
            record = CredentialRecord(
                user_id=user_id,
                data=data_dump,
            )

        key = self._key(
            self.key_config.credential,
            user_id=user_id,
            credential_id=record.id,
        )
        index_key = self._key(
            self.key_config.credential_index,
            user_id=user_id,
        )
        # 双写：记录本体（SET + 滑动 TTL）+ 索引集合（SADD）。
        # 后面所有实体都是这个套路：本体一个 key，索引一个 Set。
        await self._set_with_ttl(key, record.model_dump_json())
        await self._client.sadd(index_key, record.id)
        return record.id

    async def list_credentials(self, user_id: str) -> list[CredentialRecord]:
        """Return all credential records belonging to the given user.

        Reads the per-user credential index Set to obtain all ids, then
        fetches each record individually. Records whose keys have expired or
        been deleted externally are silently skipped.

        返回用户全部凭证。先 SMEMBERS 索引 Set 拿全部 id，再逐个 GET
        记录本体（≈ 先查索引表再回表）。key 已过期或被外部删除的记录
        静默跳过——索引里可能残留"幽灵 id"，这是 Set 索引方案的代价。

        Args:
            user_id (`str`): The owner user id.
                属主用户 id。

        Returns:
            `list[CredentialRecord]`: All credential records for the user.
                该用户的全部凭证记录。
        """
        index_key = self._key(
            self.key_config.credential_index,
            user_id=user_id,
        )
        ids = await self._client.smembers(index_key)
        records = []
        for cred_id in ids:
            raw = await self._client.get(
                self._key(
                    self.key_config.credential,
                    user_id=user_id,
                    credential_id=cred_id,
                ),
            )
            if raw:
                records.append(CredentialRecord.model_validate_json(raw))
        return records

    async def get_credential(
        self,
        user_id: str,
        credential_id: str,
    ) -> CredentialRecord | None:
        """Fetch a single credential record by id.

        按 id 取单条凭证记录（≈ selectById），不存在返回 None。
        """
        key = self._key(
            self.key_config.credential,
            user_id=user_id,
            credential_id=credential_id,
        )
        raw = await self._client.get(key)
        return CredentialRecord.model_validate_json(raw) if raw else None

    async def delete_credential(
        self,
        user_id: str,
        credential_id: str,
    ) -> bool:
        """Delete a credential record and remove it from the user's index.

        删除凭证记录并从用户索引移除（本体 DELETE + 索引 SREM，
        与写入的双写对称）。

        Args:
            user_id (`str`): The owner user id.
                属主用户 id。
            credential_id (`str`): The id of the credential to delete.
                要删除的凭证 id。

        Returns:
            `bool`: ``True`` if the record existed and was deleted,
            ``False`` if it did not exist.
            记录存在且被删除返回 True；本来就不存在返回 False。
        """
        key = self._key(
            self.key_config.credential,
            user_id=user_id,
            credential_id=credential_id,
        )
        index_key = self._key(
            self.key_config.credential_index,
            user_id=user_id,
        )
        deleted = await self._client.delete(key)
        await self._client.srem(index_key, credential_id)
        return deleted > 0

    async def upsert_mcp(self, user_id: str, mcp_record: MCPRecord) -> str:
        """Create or update an installed-MCP record for the given user.

        Keeps the name index in step with the write: the name is claimed
        for this record, and a rename releases the old one. A name held
        by a different record is rejected outright — the workspace
        relation joins on name, so two records sharing one would make
        that join ambiguous.

        创建/更新已安装 MCP 记录，并同步维护名字索引：名字归本记录
        所有，改名要释放旧名字。名字被别的记录占用直接拒绝——
        workspace 关联按名字 join，两条记录同名会让 join 产生歧义
        （≈ 唯一索引冲突抛异常）。

        Args:
            user_id (`str`): The owner user id.
                属主用户 id。
            mcp_record (`MCPRecord`): The record to write.
                要写入的记录。

        Returns:
            `str`: The id of the created or updated record.
                创建/更新后的记录 id。

        Raises:
            `ValueError`: When another record already uses the name.
                名字已被其他记录占用时抛出。
        """
        name_key = self._key(
            self.key_config.mcp_name_index,
            user_id=user_id,
        )
        # 名字唯一性检查：HGET 名字索引，占用者不是自己就拒绝。
        holder = await self._client.hget(name_key, mcp_record.client.name)
        if holder is not None and holder != mcp_record.id:
            raise ValueError(
                f"An MCP named {mcp_record.client.name!r} already exists "
                f"for this user.",
            )

        key = self._key(
            self.key_config.mcp,
            user_id=user_id,
            mcp_id=mcp_record.id,
        )
        raw = await self._client.get(key)

        mcp_record.user_id = user_id
        if raw:
            mcp_record.updated_at = datetime.now()

        await self._set_with_ttl(key, mcp_record.model_dump_json())
        await self._client.sadd(
            self._key(self.key_config.mcp_index, user_id=user_id),
            mcp_record.id,
        )
        await self._client.hset(
            name_key,
            mcp_record.client.name,
            mcp_record.id,
        )

        # 改名场景：新名字已 HSET 占坑，把旧名字从索引释放（HDEL），
        # 否则旧名字永远被这条记录"幽灵占用"。
        if raw:
            previous = MCPRecord.model_validate_json(raw).client.name
            if previous != mcp_record.client.name:
                await self._client.hdel(name_key, previous)

        return mcp_record.id

    async def list_mcps(self, user_id: str) -> list[MCPRecord]:
        """Return every installed-MCP record belonging to the user.

        返回用户全部已安装 MCP 记录（索引 Set → 逐个 GET，同凭证套路）。

        Args:
            user_id (`str`): The owner user id.
                属主用户 id。

        Returns:
            `list[MCPRecord]`: All installed-MCP records for the user.
                该用户全部已安装 MCP 记录。
        """
        index_key = self._key(self.key_config.mcp_index, user_id=user_id)
        ids = await self._client.smembers(index_key)
        records = []
        for mcp_id in ids:
            raw = await self._client.get(
                self._key(
                    self.key_config.mcp,
                    user_id=user_id,
                    mcp_id=mcp_id,
                ),
            )
            if raw:
                records.append(MCPRecord.model_validate_json(raw))
        return records

    async def get_mcp(self, user_id: str, mcp_id: str) -> MCPRecord | None:
        """Fetch a single installed-MCP record by id.

        按 id 取单条已安装 MCP 记录。
        """
        key = self._key(
            self.key_config.mcp,
            user_id=user_id,
            mcp_id=mcp_id,
        )
        raw = await self._client.get(key)
        return MCPRecord.model_validate_json(raw) if raw else None

    async def get_mcp_by_name(
        self,
        user_id: str,
        name: str,
    ) -> MCPRecord | None:
        """Fetch an installed-MCP record by its MCP name.

        按 MCP 名字查记录：名字索引 HGET 拿 id，再按 id 取本体
        （≈ 走唯一二级索引的两跳查询）。
        """
        mcp_id = await self._client.hget(
            self._key(self.key_config.mcp_name_index, user_id=user_id),
            name,
        )
        return await self.get_mcp(user_id, mcp_id) if mcp_id else None

    async def delete_mcp(self, user_id: str, mcp_id: str) -> bool:
        """Delete an installed-MCP record and drop it from both indexes.

        删除已安装 MCP 记录，并从两个索引（id Set + 名字 Hash）移除。

        Args:
            user_id (`str`): The owner user id.
                属主用户 id。
            mcp_id (`str`): The id of the record to delete.
                要删除的记录 id。

        Returns:
            `bool`: ``True`` if the record existed and was deleted.
                记录存在且被删除返回 True。
        """
        record = await self.get_mcp(user_id, mcp_id)

        deleted = await self._client.delete(
            self._key(
                self.key_config.mcp,
                user_id=user_id,
                mcp_id=mcp_id,
            ),
        )
        await self._client.srem(
            self._key(self.key_config.mcp_index, user_id=user_id),
            mcp_id,
        )
        if record:
            await self._client.hdel(
                self._key(self.key_config.mcp_name_index, user_id=user_id),
                record.client.name,
            )
        return deleted > 0

    async def upsert_skill(
        self,
        user_id: str,
        skill_record: SkillRecord,
    ) -> str:
        """Create or update an installed-skill record for the user.

        Mirrors :meth:`upsert_mcp` — see it for the name-index rules.

        创建/更新已安装 skill 记录。逻辑与 :meth:`upsert_mcp` 完全
        同构——名字索引规则见它（名字唯一约束 + 改名释放旧名）。

        Args:
            user_id (`str`): The owner user id.
                属主用户 id。
            skill_record (`SkillRecord`): The record to write.
                要写入的记录。

        Returns:
            `str`: The id of the created or updated record.
                创建/更新后的记录 id。

        Raises:
            `ValueError`: When another record already uses the name.
                名字已被其他记录占用时抛出。
        """
        name_key = self._key(
            self.key_config.skill_name_index,
            user_id=user_id,
        )
        holder = await self._client.hget(name_key, skill_record.name)
        if holder is not None and holder != skill_record.id:
            raise ValueError(
                f"A skill named {skill_record.name!r} already exists for "
                f"this user.",
            )

        key = self._key(
            self.key_config.skill,
            user_id=user_id,
            skill_id=skill_record.id,
        )
        raw = await self._client.get(key)

        skill_record.user_id = user_id
        if raw:
            skill_record.updated_at = datetime.now()

        await self._set_with_ttl(key, skill_record.model_dump_json())
        await self._client.sadd(
            self._key(self.key_config.skill_index, user_id=user_id),
            skill_record.id,
        )
        await self._client.hset(name_key, skill_record.name, skill_record.id)

        if raw:
            previous = SkillRecord.model_validate_json(raw).name
            if previous != skill_record.name:
                await self._client.hdel(name_key, previous)

        return skill_record.id

    async def list_skills(self, user_id: str) -> list[SkillRecord]:
        """Return every installed-skill record belonging to the user.

        返回用户全部已安装 skill 记录。

        Args:
            user_id (`str`): The owner user id.
                属主用户 id。

        Returns:
            `list[SkillRecord]`: All installed-skill records for the user.
                该用户全部已安装 skill 记录。
        """
        index_key = self._key(self.key_config.skill_index, user_id=user_id)
        ids = await self._client.smembers(index_key)
        records = []
        for skill_id in ids:
            raw = await self._client.get(
                self._key(
                    self.key_config.skill,
                    user_id=user_id,
                    skill_id=skill_id,
                ),
            )
            if raw:
                records.append(SkillRecord.model_validate_json(raw))
        return records

    async def get_skill(
        self,
        user_id: str,
        skill_id: str,
    ) -> SkillRecord | None:
        """Fetch a single installed-skill record by id.

        按 id 取单条已安装 skill 记录。
        """
        key = self._key(
            self.key_config.skill,
            user_id=user_id,
            skill_id=skill_id,
        )
        raw = await self._client.get(key)
        return SkillRecord.model_validate_json(raw) if raw else None

    async def get_skill_by_name(
        self,
        user_id: str,
        name: str,
    ) -> SkillRecord | None:
        """Fetch an installed-skill record by its skill name.

        按 skill 名字查记录（名字索引 HGET → 按 id 取本体）。
        """
        skill_id = await self._client.hget(
            self._key(self.key_config.skill_name_index, user_id=user_id),
            name,
        )
        if not skill_id:
            return None
        return await self.get_skill(user_id, skill_id)

    async def delete_skill(
        self,
        user_id: str,
        skill_id: str,
    ) -> bool:
        """Delete an installed-skill record and drop both index entries.

        删除已安装 skill 记录，并清掉两个索引条目（id Set + 名字 Hash）。

        Args:
            user_id (`str`): The owner user id.
                属主用户 id。
            skill_id (`str`): The id of the record to delete.
                要删除的记录 id。

        Returns:
            `bool`: ``True`` if the record existed and was deleted.
                记录存在且被删除返回 True。
        """
        record = await self.get_skill(user_id, skill_id)

        deleted = await self._client.delete(
            self._key(
                self.key_config.skill,
                user_id=user_id,
                skill_id=skill_id,
            ),
        )
        await self._client.srem(
            self._key(self.key_config.skill_index, user_id=user_id),
            skill_id,
        )
        if record:
            await self._client.hdel(
                self._key(
                    self.key_config.skill_name_index,
                    user_id=user_id,
                ),
                record.name,
            )
        return deleted > 0

    async def upsert_agent(
        self,
        user_id: str,
        agent_record: AgentRecord,
    ) -> str:
        """Persist an agent record and register it in the user's agent index.

        The caller is responsible for constructing the full `AgentRecord`
        (including its `id`). If a record with the same id already exists it
        will be overwritten.

        持久化 agent 记录并登记进用户的 agent 索引。调用方负责构造
        完整的 AgentRecord（含 id）；同 id 已存在则整体覆盖。

        Args:
            user_id (`str`):
                The owner user id.
                属主用户 id。
            agent_record (`AgentRecord`):
                The fully-populated agent record to store.
                填好全部字段的 agent 记录。

        Returns:
            `str`:
                The id of the stored agent record.
                存入的 agent 记录 id。
        """
        key = self._key(
            self.key_config.agent,
            user_id=user_id,
            agent_id=agent_record.id,
        )
        index_key = self._key(self.key_config.agent_index, user_id=user_id)
        await self._set_with_ttl(key, agent_record.model_dump_json())
        await self._client.sadd(index_key, agent_record.id)
        return agent_record.id

    async def list_agents(self, user_id: str) -> list[AgentRecord]:
        """Return user-facing agent records (``source='user'``).

        Reads the per-user agent index Set to obtain all ids, fetches
        each record individually, and **filters out team-spawned
        workers** (``source='team'``) — those are scoped to a team
        and only addressable via team detail / direct id lookup, not
        enumerated as part of the user's regular agent list.

        Records whose keys have expired or been deleted externally
        are silently skipped.

        返回面向用户的 agent 记录（``source='user'``）。索引拿 id →
        逐个取记录 → **过滤掉团队派生的 worker**（``source='team'``）
        ——worker 属于团队内部，只能通过团队详情/直接 id 访问，
        不出现在用户的常规 agent 列表里（≈ 列表查询带默认 where 条件）。
        key 已过期/被外部删除的记录静默跳过。

        Args:
            user_id (`str`): The owner user id.
                属主用户 id。

        Returns:
            `list[AgentRecord]`:
                All ``source='user'`` agent records for the user.
                该用户全部 ``source='user'`` 的 agent 记录。
        """
        index_key = self._key(self.key_config.agent_index, user_id=user_id)
        ids = await self._client.smembers(index_key)
        records = []
        for agent_id in ids:
            raw = await self._client.get(
                self._key(
                    self.key_config.agent,
                    user_id=user_id,
                    agent_id=agent_id,
                ),
            )
            if raw:
                record = AgentRecord.model_validate_json(raw)
                if record.source == "user":
                    records.append(record)
        return records

    async def get_agent(
        self,
        user_id: str,
        agent_id: str,
    ) -> AgentRecord | None:
        """Fetch a single agent record by id.

        按 id 取单条 agent 记录。
        """
        key = self._key(
            self.key_config.agent,
            user_id=user_id,
            agent_id=agent_id,
        )
        raw = await self._client.get(key)
        return AgentRecord.model_validate_json(raw) if raw else None

    async def delete_agent(self, user_id: str, agent_id: str) -> bool:
        """Delete an agent record and cascade-delete its sessions,
        schedules, and any team back-references.

        删除 agent 记录，并级联删除其会话、定时任务、团队反向引用
        （≈ 外键 ON DELETE CASCADE，但 Redis 没有外键，全靠代码手动级联）。

        Cascade order:
        级联顺序：

        1. **Sessions** — every session belonging to this agent is
           deleted via :meth:`delete_session` (which itself cascades
           message log, schedule-session index, and — if a session leads
           a team — the team).
           **会话**——该 agent 的每个会话走 :meth:`delete_session`
           删除（它自己又级联消息流水、schedule-session 索引，以及
           会话若领导团队则连团队一起删）。
        2. **Schedules** — every schedule whose ``data.agent_id`` matches
           is deleted via :meth:`delete_schedule`.
           **定时任务**——``data.agent_id`` 匹配的全部删除。
        3. **Team back-references (defensive)** — if the caller chose to
           delete the agent directly instead of going through
           :meth:`delete_team`, scan the user's teams and remove the
           agent id from both the legacy :attr:`TeamData.member_ids`
           list *and* the current :attr:`TeamData.members` list. The
           normal path (``delete_team`` iterates members and calls
           ``delete_agent`` / ``delete_session`` for each) does not
           need this scan, but it keeps team records consistent if a
           caller bypasses it. Applies to invited members too — a stale
           entry pointing at a removed agent would otherwise poison
           ``TeamSay`` routing.
           **团队反向引用（防御性）**——若调用方绕过 delete_team 直接
           删 agent，扫描用户全部团队，从旧版 member_ids 和现版
           members 两个名单里都剔除该 agent id（含受邀成员）。否则
           指向已删 agent 的残留条目会污染 TeamSay 的消息路由。
        4. **Agent record + index** — finally delete the agent key and
           remove from the per-user agent index.
           **agent 本体 + 索引**——最后删记录 key 并从索引移除。

        Args:
            user_id (`str`):
                The owner user id.
                属主用户 id。
            agent_id (`str`):
                The id of the agent to delete.
                要删除的 agent id。

        Returns:
            `bool`:
                ``True`` if the agent record existed and was deleted,
                ``False`` if it did not exist.
                记录存在且被删除返回 True；本来不存在返回 False。
        """
        # Cascade: sessions
        sessions = await self.list_sessions(user_id, agent_id)
        for session in sessions:
            await self.delete_session(user_id, agent_id, session.id)

        # Cascade: schedules owned by this agent
        schedules = await self.list_schedules(user_id)
        for schedule in schedules:
            if schedule.agent_id == agent_id:
                await self.delete_schedule(user_id, schedule.id)

        # Defensive: scrub agent_id from any team's member roster.
        # Covers both the legacy ``member_ids`` field and the current
        # ``members`` list (which additionally holds invited entries).
        # The common path (delete_team -> delete_agent / delete_session)
        # is unaffected because the team is being torn down anyway.
        teams = await self.list_teams(user_id)
        for team in teams:
            dirty = False
            if agent_id in team.data.member_ids:
                team.data.member_ids = [
                    mid for mid in team.data.member_ids if mid != agent_id
                ]
                dirty = True
            filtered_members = [
                m for m in team.data.members if m.agent_id != agent_id
            ]
            if len(filtered_members) != len(team.data.members):
                team.data.members = filtered_members
                dirty = True
            if dirty:
                await self.upsert_team(user_id, team)

        key = self._key(
            self.key_config.agent,
            user_id=user_id,
            agent_id=agent_id,
        )
        index_key = self._key(self.key_config.agent_index, user_id=user_id)
        deleted = await self._client.delete(key)
        await self._client.srem(index_key, agent_id)
        return deleted > 0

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

        When *session_id* is provided the existing session is updated.
        When *session_id* is ``None`` a new session is always created.

        为 (user, agent) 创建/更新会话。带 session_id 且记录存在则
        更新；session_id 为 None 则总是新建。注意 state=None 时不动
        已存状态——这就是 PATCH 配置不覆盖运行状态的保护点。
        """
        if session_id:
            key = self._key(
                self.key_config.session,
                user_id=user_id,
                session_id=session_id,
            )
            raw = await self._client.get(key)
            if raw:
                record = SessionRecord.model_validate_json(raw)
                record.config = config
                if state is not None:
                    record.state = state
                record.updated_at = datetime.now()
                await self._set_with_ttl(key, record.model_dump_json())
                return record

        # Use the caller-provided ``session_id`` when given so a
        # "create-if-missing under this id" call (e.g. scheduler's
        # stateful-mode session) lands at the expected key.
        new_id_kwargs = {"id": session_id} if session_id else {}
        record = SessionRecord(
            user_id=user_id,
            agent_id=agent_id,
            config=config,
            **_origin_kwargs(
                origin,
                source,
                source_schedule_id,
                source_channel_id,
                source_chat_id,
                source_chat_name,
            ),
            state=state if state is not None else AgentState(),
            **new_id_kwargs,
        )
        key = self._key(
            self.key_config.session,
            user_id=user_id,
            session_id=record.id,
        )
        index_key = self._key(
            self.key_config.session_index,
            user_id=user_id,
            agent_id=agent_id,
        )
        await self._set_with_ttl(key, record.model_dump_json())
        await self._client.sadd(index_key, record.id)

        # 按来源追加反向索引：定时任务创建的会话登记到 schedule 名下，
        # 渠道创建的登记到 channel 名下（"查这个定时任务跑出了哪些会话"
        # 就靠它，删除时也对称清理）。
        if isinstance(record.origin, ScheduleOrigin):
            schedule_session_key = self._key(
                self.key_config.schedule_session_index,
                user_id=user_id,
                schedule_id=record.origin.schedule_id,
            )
            await self._client.sadd(schedule_session_key, record.id)

        if isinstance(record.origin, ChannelOrigin):
            channel_session_key = self._key(
                self.key_config.channel_session_index,
                user_id=user_id,
                channel_id=record.origin.channel_id,
            )
            await self._client.sadd(channel_session_key, record.id)

        return record

    async def update_session_state(
        self,
        user_id: str,
        agent_id: str,
        session_id: str,
        state: AgentState,
    ) -> None:
        """Update only the mutable state of an existing session.

        只更新已有会话的可变运行状态（state），不碰 config。
        每轮 chat 结束后 ChatService 持久化进度走的就是它。

        Raises:
            KeyError: If the session does not exist.
                会话不存在时抛出。
        """
        key = self._key(
            self.key_config.session,
            user_id=user_id,
            session_id=session_id,
        )
        raw = await self._client.get(key)
        if not raw:
            raise KeyError(f"Session {session_id!r} not found.")
        record = SessionRecord.model_validate_json(raw)
        record.state = state
        record.updated_at = datetime.now()
        await self._set_with_ttl(key, record.model_dump_json())

    async def list_sessions(
        self,
        user_id: str,
        agent_id: str,
    ) -> list[SessionRecord]:
        """Return all session records for a given (user, agent) pair.

        Reads the per-agent session index Set to obtain all session ids, then
        fetches each record individually. Records whose keys have expired or
        been deleted externally are silently skipped.

        返回 (user, agent) 的全部会话记录。索引 Set 拿 id → 逐个取
        本体，过期/被删的静默跳过，最后按创建时间倒序（最新在前）。

        Args:
            user_id (`str`): The owner user id.
                属主用户 id。
            agent_id (`str`): The agent id whose sessions to list.
                要列会话的 agent id。

        Returns:
            `list[SessionRecord]`: All session records for the (user, agent)
            pair.
            该 (user, agent) 的全部会话记录。
        """
        index_key = self._key(
            self.key_config.session_index,
            user_id=user_id,
            agent_id=agent_id,
        )
        ids = await self._client.smembers(index_key)
        records = []
        for session_id in ids:
            raw = await self._client.get(
                self._key(
                    self.key_config.session,
                    user_id=user_id,
                    session_id=session_id,
                ),
            )
            if raw:
                records.append(SessionRecord.model_validate_json(raw))
        # ``(created_at, id)`` mirrors the SQL backend: ties on the
        # timestamp used to fall back to the index set's iteration
        # order, which no caller can predict and which changes as the
        # set is rewritten.
        # 排序键用 (created_at, id) 与 SQL 后端对齐：时间戳相同时
        # 以前落到 Set 的迭代顺序上——调用方无法预测且 Set 重写后会变，
        # 加 id 做次级排序键保证稳定（≈ ORDER BY created_at DESC, id DESC）。
        records.sort(key=lambda r: (r.created_at, r.id), reverse=True)
        return records

    async def get_session(
        self,
        user_id: str,
        agent_id: str,
        session_id: str,
    ) -> SessionRecord | None:
        """Fetch a single session record by id.

        按 id 取单条会话记录（就是路由层到处调的 storage.get_session）。
        """
        key = self._key(
            self.key_config.session,
            user_id=user_id,
            session_id=session_id,
        )
        raw = await self._client.get(key)
        if not raw:
            return None
        return SessionRecord.model_validate_json(raw)

    async def delete_session(
        self,
        user_id: str,
        agent_id: str,
        session_id: str,
    ) -> bool:
        """Delete a session record and cascade clean-up.

        删除会话记录并级联清理。

        Cascades:
        级联范围：

        - Existing: per-session message log, schedule-session index entry.
          原有的：本会话消息流水（List + id 索引）、schedule-session
          索引条目。
        - **NEW**: if this session is the leader of a team (``team_id``
          set AND a :class:`TeamRecord` exists with
          ``session_id == this session_id``), call :meth:`delete_team`
          first. ``delete_team`` will recursively cascade workers and
          clear ``team_id`` on this session — that clear is idempotent
          and the session itself is deleted right after, so the order is
          safe.
          **新增**：若本会话是团队 leader（team_id 有值且团队记录的
          session_id 就是本会话），先调 :meth:`delete_team` 解散团队
          ——它会递归级联 worker 并清掉本会话的 team_id；该清除是
          幂等的，且本会话紧接着就被删，顺序安全。

        Worker sessions (``team_id`` set, but the team's
        ``leader_session_id`` is **not** this session) are deleted
        without dissolving the team — the team and the surviving leader
        keep their member_ids list pointing to the now-orphaned worker
        agent. This intentional asymmetry mirrors SQL: there is no FK
        from :class:`SessionRecord` back to the agent that owns it, so
        deleting a session doesn't automatically delete the agent.

        worker 会话（有 team_id 但不是 leader）删除时**不解散团队**
        ——团队和幸存 leader 的 member_ids 仍指向已孤儿化的 worker
        agent。这种刻意的不对称与 SQL 后端一致：SessionRecord 到
        所属 agent 没有外键，删会话不会自动删 agent。

        Args:
            user_id (`str`):
                The owner user id.
                属主用户 id。
            agent_id (`str`):
                The id of the agent that owns the session (used to
                clean up the per-agent session index).
                拥有会话的 agent id（用于清理按 agent 的会话索引）。
            session_id (`str`):
                The id of the session to delete.
                要删除的会话 id。

        Returns:
            `bool`:
                ``True`` if the session existed and was deleted,
                ``False`` if no record was found.
                会话存在且被删除返回 True；没找到记录返回 False。
        """
        key = self._key(
            self.key_config.session,
            user_id=user_id,
            session_id=session_id,
        )
        raw = await self._client.get(key)
        if not raw:
            return False

        record = SessionRecord.model_validate_json(raw)

        # Cascade: if this session leads a team, dissolve it first.
        if record.team_id:
            team = await self.get_team(user_id, record.team_id)
            if team is not None and team.session_id == session_id:
                await self.delete_team(user_id, record.team_id)

        index_key = self._key(
            self.key_config.session_index,
            user_id=user_id,
            agent_id=agent_id,
        )
        msg_key = self._key(
            self.key_config.messages,
            user_id=user_id,
            session_id=session_id,
        )
        msg_index_key = self._key(
            self.key_config.message_index,
            user_id=user_id,
            session_id=session_id,
        )
        # 四连清：会话本体、会话索引、消息流水 List、消息 id 索引。
        await self._client.delete(key)
        await self._client.srem(index_key, session_id)
        await self._client.delete(msg_key, msg_index_key)

        if isinstance(record.origin, ScheduleOrigin):
            schedule_session_key = self._key(
                self.key_config.schedule_session_index,
                user_id=user_id,
                schedule_id=record.origin.schedule_id,
            )
            await self._client.srem(schedule_session_key, session_id)

        if isinstance(record.origin, ChannelOrigin):
            channel_session_key = self._key(
                self.key_config.channel_session_index,
                user_id=user_id,
                channel_id=record.origin.channel_id,
            )
            await self._client.srem(channel_session_key, session_id)

        return True

    async def list_sessions_by_schedule(
        self,
        user_id: str,
        schedule_id: str,
    ) -> list[SessionRecord]:
        """Return all sessions created by a given schedule.

        返回某定时任务创建的全部会话（走 schedule-session 反向索引）。
        """
        schedule_session_key = self._key(
            self.key_config.schedule_session_index,
            user_id=user_id,
            schedule_id=schedule_id,
        )
        ids = await self._client.smembers(schedule_session_key)
        records = []
        for session_id in ids:
            raw = await self._client.get(
                self._key(
                    self.key_config.session,
                    user_id=user_id,
                    session_id=session_id,
                ),
            )
            if raw:
                records.append(SessionRecord.model_validate_json(raw))
        # ``(created_at, id)`` mirrors the SQL backend: ties on the
        # timestamp used to fall back to the index set's iteration
        # order, which no caller can predict and which changes as the
        # set is rewritten.
        # 排序键用 (created_at, id) 与 SQL 后端对齐：时间戳相同时
        # 以前落到 Set 的迭代顺序上——调用方无法预测且 Set 重写后会变，
        # 加 id 做次级排序键保证稳定（≈ ORDER BY created_at DESC, id DESC）。
        records.sort(key=lambda r: (r.created_at, r.id), reverse=True)
        return records

    async def list_sessions_by_channel(
        self,
        user_id: str,
        channel_id: str,
    ) -> list[SessionRecord]:
        """Return all sessions derived from a given channel.

        返回某渠道派生的全部会话（走 channel-session 反向索引）。
        """
        channel_session_key = self._key(
            self.key_config.channel_session_index,
            user_id=user_id,
            channel_id=channel_id,
        )
        ids = await self._client.smembers(channel_session_key)
        records = []
        for session_id in ids:
            raw = await self._client.get(
                self._key(
                    self.key_config.session,
                    user_id=user_id,
                    session_id=session_id,
                ),
            )
            if raw:
                records.append(SessionRecord.model_validate_json(raw))
        # ``(created_at, id)`` mirrors the SQL backend: ties on the
        # timestamp used to fall back to the index set's iteration
        # order, which no caller can predict and which changes as the
        # set is rewritten.
        # 排序键用 (created_at, id) 与 SQL 后端对齐：时间戳相同时
        # 以前落到 Set 的迭代顺序上——调用方无法预测且 Set 重写后会变，
        # 加 id 做次级排序键保证稳定（≈ ORDER BY created_at DESC, id DESC）。
        records.sort(key=lambda r: (r.created_at, r.id), reverse=True)
        return records

    async def upsert_schedule(
        self,
        user_id: str,
        record: ScheduleRecord,
    ) -> str:
        """Persist a cron task record and register it in the user and global
        indexes.

        持久化定时任务记录，登记进用户索引 + 全局索引。全局索引成员
        是 ``user_id:schedule_id``——调度器要跨用户扫描全部任务。
        """
        key = self._key(
            self.key_config.schedule,
            user_id=user_id,
            schedule_id=record.id,
        )
        index_key = self._key(self.key_config.schedule_index, user_id=user_id)
        await self._set_with_ttl(key, record.model_dump_json())
        await self._client.sadd(index_key, record.id)
        await self._client.sadd(
            self.key_config.schedule_global_index,
            f"{user_id}:{record.id}",
        )
        return record.id

    async def get_schedule(
        self,
        user_id: str,
        schedule_id: str,
    ) -> ScheduleRecord | None:
        """Fetch a single cron task record by id.

        按 id 取单条定时任务记录。
        """
        key = self._key(
            self.key_config.schedule,
            user_id=user_id,
            schedule_id=schedule_id,
        )
        raw = await self._client.get(key)
        if not raw:
            return None
        return ScheduleRecord.model_validate_json(raw)

    async def list_schedules(self, user_id: str) -> list[ScheduleRecord]:
        """Return all cron task records belonging to the given user.

        返回用户全部定时任务记录。
        """
        index_key = self._key(
            self.key_config.schedule_index,
            user_id=user_id,
        )
        ids = await self._client.smembers(index_key)
        records = []
        for schedule_id in ids:
            raw = await self._client.get(
                self._key(
                    self.key_config.schedule,
                    user_id=user_id,
                    schedule_id=schedule_id,
                ),
            )
            if raw:
                records.append(ScheduleRecord.model_validate_json(raw))
        return records

    async def delete_schedule(self, user_id: str, schedule_id: str) -> bool:
        """Delete a cron task record, cascade-delete its execution sessions,
        and remove it from the user and global indexes.

        删除定时任务记录，级联删除它跑出来的执行会话，并从用户索引
        和全局索引移除。
        """
        key = self._key(
            self.key_config.schedule,
            user_id=user_id,
            schedule_id=schedule_id,
        )
        raw = await self._client.get(key)
        if not raw:
            return False

        record = ScheduleRecord.model_validate_json(raw)

        # Cascade: delete all sessions created by this schedule
        sessions = await self.list_sessions_by_schedule(user_id, schedule_id)
        for session in sessions:
            await self.delete_session(
                user_id,
                record.agent_id,
                session.id,
            )

        # Clean up the schedule session index key itself
        schedule_session_key = self._key(
            self.key_config.schedule_session_index,
            user_id=user_id,
            schedule_id=schedule_id,
        )
        await self._client.delete(schedule_session_key)

        # Delete the schedule record and its index entries
        index_key = self._key(self.key_config.schedule_index, user_id=user_id)
        await self._client.delete(key)
        await self._client.srem(index_key, schedule_id)
        await self._client.srem(
            self.key_config.schedule_global_index,
            f"{user_id}:{schedule_id}",
        )
        return True

    async def list_all_schedules(self) -> list[ScheduleRecord]:
        """Return every schedule record across all users.

        Reads the global schedule index (a Redis Set of ``user_id:schedule_id``
        pairs) and fetches each record individually.  Records whose keys have
        expired or been deleted externally are silently skipped.

        跨用户返回全部定时任务记录。读全局索引（成员是
        ``user_id:schedule_id`` 对）再逐个取本体——调度器启动时用它
        装载所有任务。过期/被删的记录静默跳过。

        Returns:
            `list[ScheduleRecord]`: All schedule records in the store.
                存储中全部定时任务记录。
        """
        entries = await self._client.smembers(
            self.key_config.schedule_global_index,
        )
        records = []
        for entry in entries:
            user_id, schedule_id = entry.split(":", 1)
            raw = await self._client.get(
                self._key(
                    self.key_config.schedule,
                    user_id=user_id,
                    schedule_id=schedule_id,
                ),
            )
            if raw:
                records.append(ScheduleRecord.model_validate_json(raw))
        return records

    # ------------------------------------------------------------------
    # Channel persistence
    # 渠道持久化（钉钉/企微等外部平台的机器人接入记录）
    # ------------------------------------------------------------------

    async def upsert_channel(
        self,
        record: ChannelRecord,
        platform_bot_id: str,
    ) -> str:
        """Persist a channel record and refresh its indexes.

        持久化渠道记录并刷新全部索引：用户索引、全局索引（对账遍历）、
        bot-id 索引（String，bot → channel_id，兼做绑定唯一性）。
        """
        key = self._key(self.key_config.channel, channel_id=record.id)
        index_key = self._key(
            self.key_config.channel_index,
            user_id=record.user_id,
        )
        botid_key = self._key(
            self.key_config.channel_botid_index,
            platform_bot_id=platform_bot_id,
        )
        await self._set_with_ttl(key, record.model_dump_json())
        await self._client.sadd(index_key, record.id)
        await self._client.sadd(self.key_config.channel_all_index, record.id)
        await self._set_with_ttl(botid_key, record.id)
        return record.id

    async def get_channel(
        self,
        channel_id: str,
    ) -> ChannelRecord | None:
        """Fetch a channel record by its global id.

        按全局 id 取渠道记录。
        """
        raw = await self._client.get(
            self._key(self.key_config.channel, channel_id=channel_id),
        )
        if not raw:
            return None
        return ChannelRecord.model_validate_json(raw)

    async def list_channels(self, user_id: str) -> list[ChannelRecord]:
        """Return all channel records owned by the given user.

        Stale entries whose record key has expired are purged from the
        user index (self-healing).

        返回用户全部渠道记录。记录 key 已过期的残留索引条目会被顺手
        清掉（自愈）——比凭证那边"只跳过不清理"更进一步。
        """
        index_key = self._key(self.key_config.channel_index, user_id=user_id)
        return await self._collect_channels(
            index_key,
            await self._client.smembers(index_key),
        )

    async def list_all_channels(self) -> list[ChannelRecord]:
        """Return every channel record across all users.

        跨用户返回全部渠道记录（对账/重连扫描用）。
        """
        index_key = self.key_config.channel_all_index
        return await self._collect_channels(
            index_key,
            await self._client.smembers(index_key),
        )

    async def _collect_channels(
        self,
        index_key: str,
        ids: "set[str]",
    ) -> list[ChannelRecord]:
        """Load channel records for ``ids``, purging stale index entries.

        按 id 集合装载渠道记录，顺手把失效条目从索引 SREM 掉（自愈）。
        """
        records: list[ChannelRecord] = []
        stale: list[str] = []
        for channel_id in ids:
            raw = await self._client.get(
                self._key(self.key_config.channel, channel_id=channel_id),
            )
            if raw:
                records.append(ChannelRecord.model_validate_json(raw))
            else:
                stale.append(channel_id)
        if stale:
            await self._client.srem(index_key, *stale)
        return records

    async def delete_channel(
        self,
        channel_id: str,
        platform_bot_id: str,
    ) -> bool:
        """Delete a channel record and clean up all indexes.

        删除渠道记录并清理全部索引（用户/全局/bot-id 三处）。
        """
        key = self._key(self.key_config.channel, channel_id=channel_id)
        raw = await self._client.get(key)
        if not raw:
            return False
        record = ChannelRecord.model_validate_json(raw)

        await self._client.delete(key)
        await self._client.srem(
            self._key(
                self.key_config.channel_index,
                user_id=record.user_id,
            ),
            channel_id,
        )
        await self._client.srem(self.key_config.channel_all_index, channel_id)
        await self._client.delete(
            self._key(
                self.key_config.channel_botid_index,
                platform_bot_id=platform_bot_id,
            ),
        )
        return True

    async def get_channel_id_by_platform_bot_id(
        self,
        platform_bot_id: str,
    ) -> str | None:
        """Return the channel id bound to a platform bot, if any.

        返回平台机器人绑定的渠道 id（没绑过返回 None）。
        入站消息路由的第一步：bot-id → channel → 找到归属。
        """
        return await self._client.get(
            self._key(
                self.key_config.channel_botid_index,
                platform_bot_id=platform_bot_id,
            ),
        )

    # ------------------------------------------------------------------
    # Message persistence
    # 消息持久化：聊天记录存档（GET /messages 的数据源）。
    # 结构 = List（有序消息 JSON）+ Set（消息 id，判重用）。
    # ------------------------------------------------------------------

    def _message_key(self, user_id: str, session_id: str) -> str:
        """Return the Redis List key for a session's messages.

        返回会话消息 List 的 key。
        """
        return self._key(
            self.key_config.messages,
            user_id=user_id,
            session_id=session_id,
        )

    def _message_index_key(self, user_id: str, session_id: str) -> str:
        """Return the Redis Set key for a session's message IDs.

        返回会话消息 id 集合（Set）的 key，用于 O(1) 判断消息是否已存在。
        """
        return self._key(
            self.key_config.message_index,
            user_id=user_id,
            session_id=session_id,
        )

    async def upsert_message(
        self,
        user_id: str,
        session_id: str,
        msg: Msg,
    ) -> None:
        """Persist a message to the session's message list.

        Read-modify-write under ``WATCH`` on the list and id-index keys
        so two concurrent writers persisting the *same* message id
        cannot both take the insert path and store it twice. Conflicts
        allow up to four attempts. Connection failures propagate because
        the server may already have committed a transaction.

        把消息持久化进会话消息 List（存在则原位更新，不存在则追加）。

        用 WATCH 盯住 List 和 id 索引两个 key 做读-改-写乐观锁：
        两个并发写者写同一消息 id 时，不可能都走"插入"路径存两份。
        WATCH/MULTI/EXEC ≈ CAS：EXEC 时被盯的 key 若被别人改过，
        事务作废抛 WatchError，重试（最多 4 次，指数退避）。
        连接失败直接上抛——因为服务端可能已提交事务，盲目重试会重复写。
        """
        key = self._message_key(user_id, session_id)
        index_key = self._message_index_key(user_id, session_id)
        payload = msg.model_dump_json()
        max_attempts = 4

        async with self._client.pipeline(transaction=True) as pipe:
            for attempt in range(max_attempts):
                # WATCH 后进入"读阶段"：此时的读结果被版本盯住，
                # MULTI 之后的写命令攒着，EXEC 时原子提交或整体作废。
                await pipe.watch(key, index_key)
                index_exists = await pipe.exists(index_key)
                message_exists = await pipe.sismember(index_key, msg.id)
                backfill_ids: set[str] = set()
                if not index_exists:
                    # Legacy list without an id index: rebuild it.
                    # 老数据只有 List 没有 id 索引：全量读出来重建索引
                    # （懒迁移，读到才补，不做批量刷库）。
                    raw_messages = await pipe.lrange(key, 0, -1)
                    backfill_ids = {
                        Msg.model_validate_json(raw).id for raw in raw_messages
                    }
                    message_exists = msg.id in backfill_ids
                index = None
                if message_exists:
                    index = await self._find_message_index(
                        key,
                        msg.id,
                        client=pipe,
                    )
                # MULTI 进入"写阶段"：以下命令只入队不执行。
                pipe.multi()
                if backfill_ids:
                    pipe.sadd(index_key, *backfill_ids)
                if index is None:
                    # 新消息：RPUSH 追加到 List 尾部 + 索引登记。
                    pipe.rpush(key, payload)
                    pipe.sadd(index_key, msg.id)
                else:
                    # 已存在：LSET 按下标原位覆盖（流式回复结束时
                    # 用最终完整消息覆盖中间态就是走这里）。
                    pipe.lset(key, index, payload)
                if self.key_ttl is not None:
                    pipe.expire(key, self.key_ttl)
                    pipe.expire(index_key, self.key_ttl)
                try:
                    # EXEC 原子提交；被 WATCH 的 key 期间被改则抛 WatchError。
                    await pipe.execute()
                    return
                except _watch_error() as exc:
                    # redis-py chains transport errors when EXEC loses its
                    # reply. A watched-key conflict has no underlying error.
                    # redis-py 在 EXEC 丢失回复时会链上传输错误；纯粹的
                    # WATCH 冲突没有底层 cause。有 cause = 连接问题，
                    # 事务可能已提交，不能重试，直接上抛。
                    if (
                        exc.__cause__ is not None
                        or (
                            exc.__context__ is not None
                            and not exc.__suppress_context__
                        )
                        or attempt + 1 == max_attempts
                    ):
                        raise
                # 乐观锁冲突：指数退避后重试（10ms/20ms/40ms）。
                await asyncio.sleep(0.01 * 2**attempt)

    async def delete_message(
        self,
        user_id: str,
        session_id: str,
        message_id: str,
    ) -> bool:
        """Delete the stored message matching ``message_id``.

        删除匹配 ``message_id`` 的已存消息：先定位下标拿到原始 JSON，
        再 LREM 按值删除 + 索引 SREM（Redis List 没有"按下标删"，
        只能按值删，所以要先读出原始串）。
        """
        key = self._message_key(user_id, session_id)
        index_key = self._message_index_key(user_id, session_id)
        index = await self._find_message_index(key, message_id)
        if index is None:
            return False
        raw = await self._client.lindex(key, index)
        if raw is None:
            return False
        async with self._client.pipeline(transaction=True) as pipe:
            pipe.lrem(key, 0, raw)
            pipe.srem(index_key, message_id)
            if self.key_ttl is not None:
                pipe.expire(key, self.key_ttl)
                pipe.expire(index_key, self.key_ttl)
            results = await pipe.execute()
        deleted = bool(results[0])
        return deleted

    async def get_message(
        self,
        user_id: str,
        session_id: str,
        message_id: str,
    ) -> Msg | None:
        """Fetch a single message by id from the session's message list.

        按 id 从会话消息 List 取单条消息。从尾部倒着逐条 LINDEX 比对
        （要找的消息通常较新；List 本身不支持按 id 查，只能扫）。
        """
        key = self._message_key(user_id, session_id)
        length = await self._client.llen(key)
        for i in range(length - 1, -1, -1):
            raw = await self._client.lindex(key, i)
            if raw:
                msg = Msg.model_validate_json(raw)
                if msg.id == message_id:
                    return msg
        return None

    async def _find_message_index(
        self,
        key: str,
        message_id: str,
        chunk_size: int = 100,
        *,
        client: Redis | None = None,
    ) -> int | None:
        """Return the index of a message in the Redis list, or ``None``.

        Scans backwards from the tail (most recent) in chunks, since
        ``before`` cursors are typically near the end.

        返回消息在 List 中的下标，找不到返回 None。从尾部（最新）
        按块倒扫——``before`` 游标通常靠近末尾，倒扫更快命中。

        Args:
            key (`str`): The Redis list key.
                List 的 key。
            message_id (`str`): The message ID to locate.
                要定位的消息 ID。
            chunk_size (`int`, optional): Number of entries fetched per
                round trip. Defaults to 100.
                每次网络往返取的条数，默认 100（LRANGE 分批，避免
                一次拉全量）。
            client (`Redis`, optional): Use the watched pipeline when
                scanning inside an upsert. Defaults to the storage client.
                upsert 内扫描时传被 WATCH 的 pipeline（读必须走同一
                连接才能纳入乐观锁监视）；默认用存储客户端。

        Returns:
            `int | None`: Zero-based index, or ``None`` if not found.
                0 起的下标；未找到返回 None。
        """
        if client is None:
            client = self._client
        end = await client.llen(key) - 1
        while end >= 0:
            start = max(end - chunk_size + 1, 0)
            raw_list = await client.lrange(key, start, end)
            for offset, raw in enumerate(reversed(raw_list)):
                if Msg.model_validate_json(raw).id == message_id:
                    return end - offset
            end = start - 1
        return None

    async def list_messages(
        self,
        user_id: str,
        session_id: str,
        limit: int = 50,
        before: str | None = None,
        **kwargs: Any,
    ) -> tuple[list[Msg], bool]:
        """Return the most recent messages with cursor-based pagination.

        Messages are returned in chronological order.

        游标分页返回最近的消息（就是 GET /messages 的底层实现）。
        返回结果按时间正序（旧→新，方便前端直接渲染）。

        Args:
            user_id (`str`): The owner user id.
                属主用户 id。
            session_id (`str`): The session id.
                会话 id。
            limit (`int`, optional): Maximum number of messages to
                return. Defaults to 50.
                返回条数上限，默认 50。
            before (`str | None`, optional): A message ID used as the
                cursor. When provided, returns messages created before
                this message. Omit to get the latest page.
                游标消息 ID。传了则返回该消息之前的（更早的）消息；
                不传取最新一页。
            **kwargs: Reserved for backward compatibility. Passing
                ``offset`` will emit a ``DeprecationWarning`` and be
                ignored.
                向后兼容保留。传 ``offset`` 会发 DeprecationWarning
                并被忽略（路由层透传下来就是为了在这里打警告）。

        Returns:
            `tuple[list[Msg], bool]`: A tuple of (messages in
            chronological order, has_more). ``has_more`` is ``True``
            when older messages exist before the returned page.
            （按时间正序的消息列表, has_more）。本页之前还有更早
            的消息时 has_more 为 True。
        """
        if "offset" in kwargs:
            warnings.warn(
                "The 'offset' parameter is deprecated and will be "
                "removed in a future version. Use 'before' for "
                "cursor-based pagination instead.",
                DeprecationWarning,
                stacklevel=2,
            )

        key = self._message_key(user_id, session_id)
        total = await self._client.llen(key)

        if total == 0:
            return [], False

        # 定位页尾：无游标 = List 末尾；有游标 = 游标消息的前一格。
        if before is None:
            end = total - 1
        else:
            idx = await self._find_message_index(key, before)
            if idx is None:
                return [], False
            end = idx - 1

        # 页头 = 页尾往前数 limit 格；LRANGE 闭区间取这一页。
        # start > 0 说明前面还有更早的消息 → has_more。
        start = max(end - limit + 1, 0)
        if end < 0:
            return [], False

        raw_list = await self._client.lrange(key, start, end)
        has_more = start > 0
        return [Msg.model_validate_json(raw) for raw in raw_list], has_more

    # ------------------------------------------------------------------
    # SOP persistence
    # SOP（标准作业流程）持久化：流程定义 + 每次执行（run）两级。
    # ------------------------------------------------------------------

    async def upsert_sop(self, user_id: str, record: SOPRecord) -> SOPRecord:
        """Persist a procedure and index it under the user.

        持久化流程定义并登记进用户索引（本体 + Set 双写套路）。
        """
        record.updated_at = datetime.now()
        await self._set_with_ttl(
            self._key(self.key_config.sop, user_id=user_id, sop_id=record.id),
            record.model_dump_json(),
        )
        await self._client.sadd(
            self._key(self.key_config.sop_index, user_id=user_id),
            record.id,
        )
        return record

    async def get_sop(self, user_id: str, sop_id: str) -> SOPRecord | None:
        """Fetch one procedure by id.

        按 id 取单个流程定义。
        """
        raw = await self._client.get(
            self._key(self.key_config.sop, user_id=user_id, sop_id=sop_id),
        )
        return SOPRecord.model_validate_json(raw) if raw else None

    async def list_sops(self, user_id: str) -> list[SOPRecord]:
        """Return every procedure in the user's index that still exists.

        返回用户索引里仍存在的全部流程定义（失效 id 跳过）。
        """
        ids = await self._client.smembers(
            self._key(self.key_config.sop_index, user_id=user_id),
        )
        records = []
        for sop_id in ids:
            record = await self.get_sop(user_id, sop_id)
            if record is not None:
                records.append(record)
        return records

    async def delete_sop(self, user_id: str, sop_id: str) -> bool:
        """Delete a procedure and every run of it.

        删除流程定义及其全部执行记录（级联：先删 run 再删定义）。
        """
        for run in await self.list_sop_runs(user_id, sop_id=sop_id):
            await self.delete_sop_run(user_id, run.id)
        await self._client.delete(
            self._key(
                self.key_config.sop_run_sop_index,
                user_id=user_id,
                sop_id=sop_id,
            ),
        )
        await self._client.srem(
            self._key(self.key_config.sop_index, user_id=user_id),
            sop_id,
        )
        deleted = await self._client.delete(
            self._key(self.key_config.sop, user_id=user_id, sop_id=sop_id),
        )
        return bool(deleted)

    async def upsert_sop_run(
        self,
        user_id: str,
        record: SOPRunRecord,
    ) -> SOPRunRecord:
        """Persist a run and index it under the user and its procedure.

        持久化一次执行记录，登记进用户索引 + 所属流程索引（双索引：
        "我的全部执行" 和 "这个流程的执行历史" 两种查询都支持）。
        """
        record.updated_at = datetime.now()
        await self._set_with_ttl(
            self._key(
                self.key_config.sop_run,
                user_id=user_id,
                sop_run_id=record.id,
            ),
            record.model_dump_json(),
        )
        await self._client.sadd(
            self._key(self.key_config.sop_run_index, user_id=user_id),
            record.id,
        )
        await self._client.sadd(
            self._key(
                self.key_config.sop_run_sop_index,
                user_id=user_id,
                sop_id=record.sop_id,
            ),
            record.id,
        )
        return record

    async def get_sop_run(
        self,
        user_id: str,
        sop_run_id: str,
    ) -> SOPRunRecord | None:
        """Fetch one run by id.

        按 id 取单次执行记录。
        """
        raw = await self._client.get(
            self._key(
                self.key_config.sop_run,
                user_id=user_id,
                sop_run_id=sop_run_id,
            ),
        )
        return SOPRunRecord.model_validate_json(raw) if raw else None

    async def list_sop_runs(
        self,
        user_id: str,
        sop_id: str | None = None,
        phase: SOPPhase | None = None,
    ) -> list[SOPRunRecord]:
        """Return the user's runs, newest first. ``phase`` is filtered
        after reading, since Redis has no index for it.

        返回用户的执行记录，最新在前。``phase``（阶段）没有索引，
        只能读出来之后内存过滤（≈ 无索引列的 where 走全扫）。
        """
        index_key = (
            self._key(self.key_config.sop_run_index, user_id=user_id)
            if sop_id is None
            else self._key(
                self.key_config.sop_run_sop_index,
                user_id=user_id,
                sop_id=sop_id,
            )
        )
        records = []
        for run_id in await self._client.smembers(index_key):
            record = await self.get_sop_run(user_id, run_id)
            if record is not None and phase in (None, record.state.phase):
                records.append(record)
        return sorted(
            records,
            key=lambda _: (_.created_at, _.id),
            reverse=True,
        )

    async def update_sop_run(
        self,
        user_id: str,
        sop_run_id: str,
        state: SOPRunState,
        sessions: dict[str, str] | None = None,
    ) -> None:
        """Read-modify-write the run record; raises if absent.

        读-改-写执行记录（更新 state/sessions）；记录不存在抛 KeyError。
        """
        record = await self.get_sop_run(user_id, sop_run_id)
        if record is None:
            raise KeyError(f"SOP run {sop_run_id!r} not found.")
        record.state = state
        if sessions is not None:
            record.sessions = sessions
        await self.upsert_sop_run(user_id, record)

    async def delete_sop_run(self, user_id: str, sop_run_id: str) -> bool:
        """Delete one run, its sessions, and both index entries.

        删除单次执行记录、它派生的会话、以及两个索引条目。
        """
        record = await self.get_sop_run(user_id, sop_run_id)
        if record is None:
            return False
        for session_id in record.sessions.values():
            # Redis keys sessions by id alone; the agent id comes back
            # off the record.
            # Redis 的会话 key 只按会话 id 编址；agent_id 从查回的
            # 记录里拿（所以下面 get_session 先传空串占位）。
            session = await self.get_session(user_id, "", session_id)
            if session is not None:
                await self.delete_session(
                    user_id,
                    session.agent_id,
                    session_id,
                )
        await self._client.srem(
            self._key(self.key_config.sop_run_index, user_id=user_id),
            sop_run_id,
        )
        await self._client.srem(
            self._key(
                self.key_config.sop_run_sop_index,
                user_id=user_id,
                sop_id=record.sop_id,
            ),
            sop_run_id,
        )
        await self._client.delete(
            self._key(
                self.key_config.sop_run,
                user_id=user_id,
                sop_run_id=sop_run_id,
            ),
        )
        return True

    # ------------------------------------------------------------------
    # Team persistence
    # 团队持久化（leader 会话 + worker 成员的组织关系）
    # ------------------------------------------------------------------

    async def upsert_team(
        self,
        user_id: str,
        record: TeamRecord,
    ) -> TeamRecord:
        """Persist a team record and register it in the user's team index.

        持久化团队记录并登记进用户团队索引。

        Args:
            user_id (`str`):
                The owner user id. Used to scope both the record key and
                the per-user team index.
                属主用户 id，同时限定记录 key 和用户团队索引的范围。
            record (`TeamRecord`):
                The team record to persist. Its ``id`` is used as the
                primary key; an existing record with the same id is
                overwritten. ``updated_at`` is refreshed to ``datetime.now()``
                before writing.
                要持久化的团队记录。id 作主键，同 id 覆盖；写入前
                updated_at 刷新为当前时间。

        Returns:
            `TeamRecord`:
                The stored record (with refreshed ``updated_at``).
                存入的记录（updated_at 已刷新）。
        """
        record.updated_at = datetime.now()
        key = self._key(
            self.key_config.team,
            user_id=user_id,
            team_id=record.id,
        )
        index_key = self._key(self.key_config.team_index, user_id=user_id)
        await self._set_with_ttl(key, record.model_dump_json())
        await self._client.sadd(index_key, record.id)
        return record

    async def get_team(
        self,
        user_id: str,
        team_id: str,
    ) -> TeamRecord | None:
        """Fetch a single team record by id.

        按 id 取单条团队记录。

        Args:
            user_id (`str`):
                The owner user id.
                属主用户 id。
            team_id (`str`):
                The team id to look up.
                要查的团队 id。

        Returns:
            `TeamRecord | None`:
                The record, or ``None`` if no record exists at the
                ``(user_id, team_id)`` key (e.g. expired or never created).
                记录；(user_id, team_id) key 上无记录（已过期或从未
                创建）时返回 None。
        """
        key = self._key(
            self.key_config.team,
            user_id=user_id,
            team_id=team_id,
        )
        raw = await self._client.get(key)
        if not raw:
            return None
        return TeamRecord.model_validate_json(raw)

    async def list_teams(self, user_id: str) -> list[TeamRecord]:
        """Return all team records belonging to the given user.

        Reads the per-user team index (a Redis Set of team ids) and fetches
        each record individually. Records whose keys have expired or been
        deleted externally are silently skipped.

        返回用户全部团队记录。索引 Set 拿 id → 逐个取本体，失效记录
        静默跳过。

        Args:
            user_id (`str`):
                The owner user id whose teams to list.
                要列团队的属主用户 id。

        Returns:
            `list[TeamRecord]`:
                All team records for the user, in arbitrary order (the
                index is a Set).
                用户全部团队记录，顺序不定（索引是 Set 无序）。
        """
        index_key = self._key(self.key_config.team_index, user_id=user_id)
        ids = await self._client.smembers(index_key)
        records: list[TeamRecord] = []
        for team_id in ids:
            raw = await self._client.get(
                self._key(
                    self.key_config.team,
                    user_id=user_id,
                    team_id=team_id,
                ),
            )
            if raw:
                records.append(TeamRecord.model_validate_json(raw))
        return records

    async def set_session_team_id(
        self,
        user_id: str,
        session_id: str,
        team_id: str | None,
    ) -> None:
        """Set or clear ``team_id`` on an existing session record.

        Bypasses :meth:`upsert_session` because that method does not
        allow writing ``team_id`` (which is a relation column the
        application normally only mutates via team operations).
        Idempotent: a no-op if the session does not exist or already
        holds the given value.

        设置/清除已有会话记录上的 ``team_id``。绕开 upsert_session
        是因为它不允许写 team_id——这是关系字段，正常只由团队操作
        变更（≈ 关系列只给专门的 DAO 方法写）。幂等：会话不存在或
        值已相同则无操作。

        Args:
            user_id (`str`):
                The owner user id.
                属主用户 id。
            session_id (`str`):
                The session whose ``team_id`` should be updated.
                要更新 team_id 的会话。
            team_id (`str | None`):
                The new value. ``None`` detaches the session from any
                team (used by :meth:`delete_team` and by the team
                service when a session leaves a team).
                新值。None 表示脱离团队（delete_team 和会话退队时用）。
        """
        key = self._key(
            self.key_config.session,
            user_id=user_id,
            session_id=session_id,
        )
        raw = await self._client.get(key)
        if not raw:
            return
        record = SessionRecord.model_validate_json(raw)
        if record.team_id == team_id:
            return
        record.team_id = team_id
        record.updated_at = datetime.now()
        await self._set_with_ttl(key, record.model_dump_json())

    async def delete_team(self, user_id: str, team_id: str) -> bool:
        """Delete a team record and cascade-clean its members by role.

        删除团队记录，并按成员角色区分地级联清理。

        Cascade order (mirrors what SQL's ``ON DELETE CASCADE`` would do
        for the same set of foreign keys, but role-aware to honour the
        ``AgentInvite`` semantics — see :class:`TeamMember`):

        级联顺序（等价于 SQL 对同组外键做 ON DELETE CASCADE，但要
        区分角色以尊重 AgentInvite 借用语义）：

        1. Materialise the member roster via
           :func:`ensure_team_members` (which migrates legacy
           ``member_ids``-only records on first read). For each entry:
           先物化成员名册（ensure_team_members 会在首读时顺手迁移
           只有旧版 member_ids 的记录）。对每个成员：

           - ``role == "created"`` — the member was spawned by
             ``AgentCreate`` and lives only for this team. Delete it in
             full via :meth:`delete_agent`, which cascades that
             worker's session.
             role="created"：团队创建的 worker，只为团队而活 →
             delete_agent 整个删掉（连带其会话）。
           - ``role == "invited"`` — the member is a pre-existing
             user-owned agent that was borrowed via ``AgentInvite``.
             Only remove the team-scoped session from the team owner's
             namespace via
             :meth:`delete_session`; the underlying
             :class:`AgentRecord` and its other sessions must survive.
             role="invited"：借调来的用户已有 agent → 只删团队范围内
             的那个会话，agent 本体和它的其他会话必须存活
             （≈ 解除关联而非删除实体）。

        2. Clear ``team_id`` on the leader session (referenced by
           :attr:`TeamRecord.session_id`) — semantically equivalent to
           ``ON DELETE SET NULL`` for that direction of the relationship.
           Idempotent if the session has already been deleted (no-op).
           清掉 leader 会话的 team_id——语义等价于该方向关系的
           ON DELETE SET NULL。会话已删则幂等无操作。
        3. Delete the :class:`TeamRecord` key and remove it from the
           per-user team index.
           删团队记录 key 并从用户团队索引移除。

        The cascade is best-effort: Redis has no cross-key transaction,
        so a process crash mid-cascade may leave residue. Each step is
        idempotent so retries are safe.

        级联是尽力而为：Redis 没有跨 key 事务，中途崩溃可能留残渣；
        每一步都幂等，重试安全（≈ 无事务的补偿式清理）。

        Args:
            user_id (`str`):
                The owner user id.
                属主用户 id。
            team_id (`str`):
                The id of the team to delete.
                要删除的团队 id。

        Returns:
            `bool`:
                ``True`` if the team record existed and was deleted,
                ``False`` if no record was found at the
                ``(user_id, team_id)`` key.
                团队存在且被删除返回 True；key 上无记录返回 False。
        """
        # Local import to avoid a top-level cycle between _utils (which
        # imports TeamMember from _model) and _base (which imports the
        # abstract StorageBase from this module hierarchy).
        # 函数内局部导入避免顶层循环依赖（_utils ↔ _base 互相引用）。
        from ._utils import _ensure_team_members

        team = await self.get_team(user_id, team_id)
        if team is None:
            # Make sure the index is also clean if the record vanished
            # for any reason.
            # 记录因任何原因消失时，也要保证索引干净（顺手自愈）。
            index_key = self._key(self.key_config.team_index, user_id=user_id)
            await self._client.srem(index_key, team_id)
            return False

        # Role-aware member cleanup — see docstring above.
        # 按角色区分清理：created 整删，invited 只删团队会话。
        members = await _ensure_team_members(self, user_id, team)
        for member in members:
            if member.role == "created":
                await self.delete_agent(member.owner_id, member.agent_id)
            else:  # invited
                await self.delete_session(
                    user_id,
                    member.agent_id,
                    member.session_id,
                )

        # Clear team_id on the leader session (idempotent)
        await self.set_session_team_id(user_id, team.session_id, None)

        # Delete the TeamRecord key + index entry
        key = self._key(
            self.key_config.team,
            user_id=user_id,
            team_id=team_id,
        )
        existed = await self._client.delete(key)
        index_key = self._key(self.key_config.team_index, user_id=user_id)
        await self._client.srem(index_key, team_id)
        return bool(existed)

    # ------------------------------------------------------------------
    # Knowledge base persistence
    # 知识库持久化（RAG：库记录 + 文档记录两级）
    # ------------------------------------------------------------------

    async def upsert_knowledge_base(
        self,
        user_id: str,
        record: KnowledgeBaseRecord,
    ) -> KnowledgeBaseRecord:
        """Persist a knowledge base record and register it in the user index.

        If a record with the same ``id`` already exists it is overwritten
        and ``updated_at`` is refreshed; ``created_at`` is preserved.

        持久化知识库记录并登记进用户索引。同 id 已存在则覆盖并刷新
        updated_at，created_at 保留（创建时间不可变）。

        Args:
            user_id (`str`):
                The owner user id.
                属主用户 id。
            record (`KnowledgeBaseRecord`):
                The fully-populated record to store.
                填好全部字段的记录。

        Returns:
            `KnowledgeBaseRecord`:
                The stored record (with ``updated_at`` refreshed).
                存入的记录（updated_at 已刷新）。
        """
        if record.user_id != user_id:
            raise ValueError(
                "record.user_id does not match the given user_id.",
            )

        key = self._key(
            self.key_config.knowledge_base,
            user_id=user_id,
            knowledge_base_id=record.id,
        )
        existing_raw = await self._client.get(key)
        if existing_raw:
            existing = KnowledgeBaseRecord.model_validate_json(existing_raw)
            record.created_at = existing.created_at
        record.updated_at = datetime.now()

        index_key = self._key(
            self.key_config.knowledge_base_index,
            user_id=user_id,
        )
        await self._set_with_ttl(key, record.model_dump_json())
        await self._client.sadd(index_key, record.id)
        return record

    async def get_knowledge_base(
        self,
        user_id: str,
        knowledge_base_id: str,
    ) -> KnowledgeBaseRecord | None:
        """Fetch a single knowledge base record by id.

        按 id 取单条知识库记录。

        Args:
            user_id (`str`):
                The owner user id.
                属主用户 id。
            knowledge_base_id (`str`):
                The knowledge base id.
                知识库 id。

        Returns:
            `KnowledgeBaseRecord | None`:
                The record, or ``None`` if not found.
                记录；未找到返回 None。
        """
        key = self._key(
            self.key_config.knowledge_base,
            user_id=user_id,
            knowledge_base_id=knowledge_base_id,
        )
        raw = await self._client.get(key)
        return KnowledgeBaseRecord.model_validate_json(raw) if raw else None

    async def list_knowledge_bases(
        self,
        user_id: str,
    ) -> list[KnowledgeBaseRecord]:
        """List all knowledge base records belonging to the given user.

        Reads the per-user knowledge base index Set to obtain all ids,
        then fetches each record individually. Records whose keys have
        expired or been deleted externally are silently skipped.

        列出用户全部知识库记录（索引 → 逐个取，失效跳过）。

        Args:
            user_id (`str`):
                The owner user id.
                属主用户 id。

        Returns:
            `list[KnowledgeBaseRecord]`:
                All knowledge base records for the user.
                该用户全部知识库记录。
        """
        index_key = self._key(
            self.key_config.knowledge_base_index,
            user_id=user_id,
        )
        ids = await self._client.smembers(index_key)
        records: list[KnowledgeBaseRecord] = []
        for kb_id in ids:
            raw = await self._client.get(
                self._key(
                    self.key_config.knowledge_base,
                    user_id=user_id,
                    knowledge_base_id=kb_id,
                ),
            )
            if raw:
                records.append(
                    KnowledgeBaseRecord.model_validate_json(raw),
                )
        return records

    async def delete_knowledge_base(
        self,
        user_id: str,
        knowledge_base_id: str,
    ) -> bool:
        """Delete a knowledge base record and remove it from the index.

        Cascades the per-knowledge-base document index: every
        :class:`KnowledgeDocumentRecord` indexed under the KB is
        removed from storage so no orphan documents survive the KB
        deletion.  Cleanup of the underlying vector store collection
        and blob payloads remains the caller's responsibility (the
        manager + the blob store, respectively).

        删除知识库记录并移出索引。级联删库下全部文档记录，不留孤儿
        文档。但底层向量库 collection 和 blob 文件字节的清理不归这里
        ——分别归 manager 和 blob store 负责（存储层只管自己的记录）。

        Args:
            user_id (`str`):
                The owner user id.
                属主用户 id。
            knowledge_base_id (`str`):
                The id of the record to delete.
                要删除的知识库 id。

        Returns:
            `bool`:
                ``True`` if the record existed and was deleted,
                ``False`` if not found.
                存在且被删除返回 True；未找到返回 False。
        """
        # Cascade: drop every document record so the sweeper does not
        # later try to redispatch leases for a KB that no longer exists.
        # 级联删全部文档记录，防止清扫器之后还为已不存在的库重派租约。
        documents = await self.list_knowledge_documents(
            user_id,
            knowledge_base_id,
        )
        for document in documents:
            await self.delete_knowledge_document(
                user_id,
                knowledge_base_id,
                document.id,
            )

        key = self._key(
            self.key_config.knowledge_base,
            user_id=user_id,
            knowledge_base_id=knowledge_base_id,
        )
        index_key = self._key(
            self.key_config.knowledge_base_index,
            user_id=user_id,
        )
        deleted = await self._client.delete(key)
        await self._client.srem(index_key, knowledge_base_id)
        return deleted > 0

    # ------------------------------------------------------------------
    # Knowledge document persistence
    # 知识库文档持久化（文档记录 + 库内索引 + 全局清扫索引）
    # ------------------------------------------------------------------

    def _document_key(
        self,
        user_id: str,
        knowledge_base_id: str,
        document_id: str,
    ) -> str:
        """Format the Redis key for one document record.

        拼单条文档记录的 key。
        """
        return self._key(
            self.key_config.knowledge_document,
            user_id=user_id,
            knowledge_base_id=knowledge_base_id,
            document_id=document_id,
        )

    def _document_index_key(
        self,
        user_id: str,
        knowledge_base_id: str,
    ) -> str:
        """Format the per-KB document index Set key.

        拼库内文档索引 Set 的 key。
        """
        return self._key(
            self.key_config.knowledge_document_index,
            user_id=user_id,
            knowledge_base_id=knowledge_base_id,
        )

    def _document_global_token(
        self,
        user_id: str,
        knowledge_base_id: str,
        document_id: str,
    ) -> str:
        """Encode (user_id, kb_id, doc_id) for the global sweeper index.

        把三元组编码成全局清扫索引的成员串 ``user:kb:doc``。
        """
        return f"{user_id}:{knowledge_base_id}:{document_id}"

    async def upsert_knowledge_document(
        self,
        user_id: str,
        record: KnowledgeDocumentRecord,
    ) -> KnowledgeDocumentRecord:
        """Persist a document record and update its indexes.

        If a record with the same ``id`` already exists it is
        overwritten and ``updated_at`` refreshed; ``created_at`` is
        preserved.

        持久化文档记录并更新索引（库内索引 + 全局清扫索引两处）。
        同 id 覆盖，updated_at 刷新、created_at 保留。

        Args:
            user_id (`str`):
                The owner user id.  Must match ``record.user_id``.
                属主用户 id，必须与 record.user_id 一致（防串号）。
            record (`KnowledgeDocumentRecord`):
                The fully-populated record to persist.
                填好全部字段的记录。

        Returns:
            `KnowledgeDocumentRecord`:
                The stored record (with ``updated_at`` refreshed).
                存入的记录（updated_at 已刷新）。
        """
        if record.user_id != user_id:
            raise ValueError(
                "record.user_id does not match the given user_id.",
            )

        key = self._document_key(
            user_id,
            record.knowledge_base_id,
            record.id,
        )
        existing_raw = await self._client.get(key)
        if existing_raw:
            existing = KnowledgeDocumentRecord.model_validate_json(
                existing_raw,
            )
            record.created_at = existing.created_at
        record.updated_at = datetime.now()

        await self._set_with_ttl(key, record.model_dump_json())
        await self._client.sadd(
            self._document_index_key(user_id, record.knowledge_base_id),
            record.id,
        )
        await self._client.sadd(
            self.key_config.knowledge_document_global_index,
            self._document_global_token(
                user_id,
                record.knowledge_base_id,
                record.id,
            ),
        )
        return record

    async def get_knowledge_document(
        self,
        user_id: str,
        knowledge_base_id: str,
        document_id: str,
    ) -> KnowledgeDocumentRecord | None:
        """Fetch a single knowledge document record by id.

        按 id 取单条知识库文档记录。
        """
        raw = await self._client.get(
            self._document_key(user_id, knowledge_base_id, document_id),
        )
        return (
            KnowledgeDocumentRecord.model_validate_json(raw) if raw else None
        )

    async def list_knowledge_documents(
        self,
        user_id: str,
        knowledge_base_id: str,
    ) -> list[KnowledgeDocumentRecord]:
        """List all documents in a knowledge base.

        Reads the per-KB document index Set and fetches each record.
        Records whose keys have expired or been deleted externally are
        silently skipped.

        列出知识库全部文档（库内索引 → 逐个取，失效跳过）。
        """
        ids = await self._client.smembers(
            self._document_index_key(user_id, knowledge_base_id),
        )
        records: list[KnowledgeDocumentRecord] = []
        for document_id in ids:
            raw = await self._client.get(
                self._document_key(user_id, knowledge_base_id, document_id),
            )
            if raw:
                records.append(
                    KnowledgeDocumentRecord.model_validate_json(raw),
                )
        return records

    async def delete_knowledge_document(
        self,
        user_id: str,
        knowledge_base_id: str,
        document_id: str,
    ) -> bool:
        """Delete a document record and remove it from the indexes.

        删除文档记录并从两个索引（库内 + 全局清扫）移除。
        """
        key = self._document_key(user_id, knowledge_base_id, document_id)
        deleted = await self._client.delete(key)
        await self._client.srem(
            self._document_index_key(user_id, knowledge_base_id),
            document_id,
        )
        await self._client.srem(
            self.key_config.knowledge_document_global_index,
            self._document_global_token(
                user_id,
                knowledge_base_id,
                document_id,
            ),
        )
        return deleted > 0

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

        Reads the record, mutates the status fields in memory, and
        writes it back.  Not atomic across multiple writers — relies
        on the indexing worker holding the lease, which serialises
        status transitions for a single document.

        只更新文档记录的状态相关字段（status/error/chunk_count）。
        读-改-写，多写者间**不保证原子**——靠索引 worker 持有租约
        来串行化单文档的状态迁移（谁持锁谁才能改状态，所以不需要
        再加 WATCH）。
        """
        key = self._document_key(user_id, knowledge_base_id, document_id)
        raw = await self._client.get(key)
        if not raw:
            return
        record = KnowledgeDocumentRecord.model_validate_json(raw)
        record.status = status
        if error is not None:
            record.data.error = error
        if chunk_count is not None:
            record.data.chunk_count = chunk_count
        record.updated_at = datetime.now()
        await self._set_with_ttl(key, record.model_dump_json())

    async def retry_knowledge_document(
        self,
        user_id: str,
        knowledge_base_id: str,
        document_id: str,
    ) -> bool:
        """WATCH the exact error record so only one retry can reset it.

        WATCH 盯住那条 error 记录，保证并发重试只有一个能把状态
        重置回 pending（CAS 语义：条件不满足——不是 error、已被
        别人持有租约等——直接放弃返回 False）。
        """
        key = self._document_key(user_id, knowledge_base_id, document_id)
        async with self._client.pipeline(transaction=True) as pipe:
            for _ in range(3):
                try:
                    await pipe.watch(key)
                    raw = await pipe.get(key)
                    if not raw:
                        await pipe.unwatch()
                        return False
                    record = KnowledgeDocumentRecord.model_validate_json(raw)
                    if (
                        record.user_id != user_id
                        or record.knowledge_base_id != knowledge_base_id
                        or record.status != "error"
                        or record.processing_node is not None
                        or record.lease_expires_at is not None
                    ):
                        await pipe.unwatch()
                        return False
                    record.status = "pending"
                    record.data.error = None
                    record.data.chunk_count = 0
                    record.updated_at = datetime.now()
                    record.retry_started_at = record.updated_at
                    pipe.multi()
                    pipe.set(key, record.model_dump_json())
                    if self.key_ttl is not None:
                        pipe.expire(key, self.key_ttl)
                    await pipe.execute()
                    return True
                except _watch_error():
                    continue
        return False

    async def acquire_knowledge_document_lease(
        self,
        user_id: str,
        knowledge_base_id: str,
        document_id: str,
        processing_node: str,
        lease_ttl: timedelta,
        now: datetime | None = None,
    ) -> bool:
        """Compare-and-swap acquisition of the processing lease.

        Implementation is a read-modify-write under a per-document
        ``WATCH`` so two workers racing on the same document cannot
        both win.  Redis ``WATCH`` aborts the transaction if the key
        changes between WATCH and EXEC; we retry a few times on
        ``WatchError`` and otherwise give up (treating the contention
        as "someone else already holds the lease").

        CAS 方式抢占文档处理租约（≈ 抢分布式锁，但锁字段内嵌在
        记录 JSON 里而不是独立 key）。按文档 WATCH 做读-改-写，
        两个 worker 抢同一文档不可能都赢。WATCH 到 EXEC 之间 key
        被改则事务作废，WatchError 重试几次后放弃——把竞争失败
        视为"别人已持有租约"。持有者未过期则直接返回 False。
        """
        now = now or datetime.now()
        new_deadline = now + lease_ttl

        async with self._client.pipeline(transaction=True) as pipe:
            for _ in range(3):
                try:
                    key = self._document_key(
                        user_id,
                        knowledge_base_id,
                        document_id,
                    )
                    await pipe.watch(key)
                    raw = await pipe.get(key)
                    if not raw:
                        await pipe.unwatch()
                        return False
                    record = KnowledgeDocumentRecord.model_validate_json(raw)
                    if (
                        record.retry_started_at is not None
                        and record.status in ("ready", "error")
                    ):
                        await pipe.unwatch()
                        return False
                    holder = record.processing_node
                    deadline = record.lease_expires_at
                    if (
                        holder is not None
                        and deadline is not None
                        and deadline > now
                    ):
                        await pipe.unwatch()
                        return False
                    record.processing_node = processing_node
                    record.lease_expires_at = new_deadline
                    record.updated_at = now
                    pipe.multi()
                    pipe.set(key, record.model_dump_json())
                    if self.key_ttl is not None:
                        pipe.expire(key, self.key_ttl)
                    await pipe.execute()
                    return True
                except _watch_error():
                    # Another writer touched the key between WATCH and
                    # EXEC; loop and re-read.
                    continue
            return False

    async def renew_knowledge_document_lease(
        self,
        user_id: str,
        knowledge_base_id: str,
        document_id: str,
        processing_node: str,
        lease_ttl: timedelta,
        now: datetime | None = None,
    ) -> bool:
        """Extend the lease this worker already holds.

        续租本 worker 已持有的租约（先验证 processing_node 是自己，
        再把 lease_expires_at 重置为 now+ttl——重置非累加；
        ≈ Redisson 看门狗续期）。
        """
        now = now or datetime.now()
        new_deadline = now + lease_ttl

        async with self._client.pipeline(transaction=True) as pipe:
            for _ in range(3):
                try:
                    key = self._document_key(
                        user_id,
                        knowledge_base_id,
                        document_id,
                    )
                    await pipe.watch(key)
                    raw = await pipe.get(key)
                    if not raw:
                        await pipe.unwatch()
                        return False
                    record = KnowledgeDocumentRecord.model_validate_json(raw)
                    if record.processing_node != processing_node:
                        await pipe.unwatch()
                        return False
                    record.lease_expires_at = new_deadline
                    record.updated_at = now
                    pipe.multi()
                    pipe.set(key, record.model_dump_json())
                    if self.key_ttl is not None:
                        pipe.expire(key, self.key_ttl)
                    await pipe.execute()
                    return True
                except _watch_error():
                    continue
            return False

    async def release_knowledge_document_lease(
        self,
        user_id: str,
        knowledge_base_id: str,
        document_id: str,
        processing_node: str,
    ) -> None:
        """Release the lease only if this worker still owns it.

        仅当租约仍归本 worker 时才释放（先比对 processing_node，
        ≈ 放分布式锁前比对 token，防止误放别人的锁）。
        """
        async with self._client.pipeline(transaction=True) as pipe:
            for _ in range(3):
                try:
                    key = self._document_key(
                        user_id,
                        knowledge_base_id,
                        document_id,
                    )
                    await pipe.watch(key)
                    raw = await pipe.get(key)
                    if not raw:
                        await pipe.unwatch()
                        return
                    record = KnowledgeDocumentRecord.model_validate_json(raw)
                    if record.processing_node != processing_node:
                        await pipe.unwatch()
                        return
                    record.processing_node = None
                    record.lease_expires_at = None
                    record.updated_at = datetime.now()
                    pipe.multi()
                    pipe.set(key, record.model_dump_json())
                    if self.key_ttl is not None:
                        pipe.expire(key, self.key_ttl)
                    await pipe.execute()
                    return
                except _watch_error():
                    continue

    async def _get_indexed_document(
        self,
        token: str,
    ) -> KnowledgeDocumentRecord | None:
        """Resolve a sweeper entry without splitting a namespaced owner.

        解析清扫索引条目为文档记录，且不拆坏带命名空间的属主 id。
        """
        # Generated KB and document IDs contain no colons.
        # 生成的 KB/文档 id 不含冒号，所以从右往左切两刀，
        # 剩下的整体是 user_id（user_id 本身可能含冒号）。
        parts = token.rsplit(":", 2)
        if len(parts) != 3:
            return None
        record = await self.get_knowledge_document(*parts)
        if record is None and ":" in parts[0]:
            # Older callers may have supplied a colon in the document ID.
            # 兼容老调用方：文档 ID 里带过冒号的，改从左切两刀再试。
            return await self.get_knowledge_document(*token.split(":", 2))
        return record

    async def list_knowledge_documents_with_expired_lease(
        self,
        now: datetime | None = None,
    ) -> list[KnowledgeDocumentRecord]:
        """Return non-terminal documents whose lease has expired.

        Reads the global document index and filters in-memory — there
        is no Redis-side filter primitive that knows about our nested
        ``data.lease_expires_at`` field.  For production deployments
        with very large document counts a secondary index would pay
        off, but for the v1 workload the global scan is acceptable
        because the sweep runs on a slow cadence (minutes) and only
        cares about the small subset of non-terminal documents.

        返回租约已过期的非终态文档（worker 挂了没释放锁的"僵尸任务"，
        清扫器据此重新派发）。读全局索引后**内存过滤**——Redis 没有
        能理解嵌套 JSON 字段的过滤原语。文档量巨大的生产部署值得建
        二级索引，但 v1 负载下全扫可接受：清扫是分钟级慢节奏，
        且只关心非终态文档这个小子集。
        """
        now = now or datetime.now()
        terminal = {"ready", "error"}
        tokens = await self._client.smembers(
            self.key_config.knowledge_document_global_index,
        )
        records: list[KnowledgeDocumentRecord] = []
        for token in tokens:
            record = await self._get_indexed_document(token)
            if record is None:
                continue
            if record.status in terminal:
                continue
            if record.processing_node is None:
                continue
            if (
                record.lease_expires_at is not None
                and record.lease_expires_at < now
            ):
                records.append(record)
        return records

    async def list_knowledge_documents_pending_since(
        self,
        threshold: datetime,
    ) -> list[KnowledgeDocumentRecord]:
        """Return documents stuck in ``pending`` since before ``threshold``.

        返回卡在 pending 状态超过阈值时间的文档（一直没人认领的
        漏网任务，清扫器兜底重派）。
        """
        tokens = await self._client.smembers(
            self.key_config.knowledge_document_global_index,
        )
        records: list[KnowledgeDocumentRecord] = []
        for token in tokens:
            record = await self._get_indexed_document(token)
            if record is None:
                continue
            if record.status != "pending":
                continue
            if (record.retry_started_at or record.created_at) < threshold:
                records.append(record)
        return records

    # ------------------------------------------------------------------
    # Voice profile persistence
    # 音色档案持久化（TTS 自定义声音）
    # ------------------------------------------------------------------

    async def upsert_voice_profile(
        self,
        user_id: str,
        record: VoiceProfileRecord,
    ) -> str:
        """Create or update a voice profile record.

        创建/更新音色档案记录（本体 + 索引双写套路）。

        Args:
            user_id (`str`): The owner user id.
                属主用户 id。
            record (`VoiceProfileRecord`): The voice profile record.
                音色档案记录。

        Returns:
            `str`: The id of the stored voice profile.
                存入的音色档案 id。
        """
        record.user_id = user_id
        record.updated_at = datetime.now()
        key = self._key(
            self.key_config.voice_profile,
            user_id=user_id,
            profile_id=record.id,
        )
        index_key = self._key(
            self.key_config.voice_profile_index,
            user_id=user_id,
        )
        await self._set_with_ttl(key, record.model_dump_json())
        await self._client.sadd(index_key, record.id)
        return record.id

    async def get_voice_profile(
        self,
        user_id: str,
        profile_id: str,
    ) -> VoiceProfileRecord | None:
        """Fetch a single voice profile record by id.

        按 id 取单条音色档案记录。
        """
        key = self._key(
            self.key_config.voice_profile,
            user_id=user_id,
            profile_id=profile_id,
        )
        raw = await self._client.get(key)
        if raw:
            return VoiceProfileRecord.model_validate_json(raw)
        return None

    async def list_voice_profiles(
        self,
        user_id: str,
    ) -> list[VoiceProfileRecord]:
        """List all voice profiles for a given user.

        列出用户全部音色档案。
        """
        index_key = self._key(
            self.key_config.voice_profile_index,
            user_id=user_id,
        )
        ids = await self._client.smembers(index_key)
        records: list[VoiceProfileRecord] = []
        for profile_id in ids:
            raw = await self._client.get(
                self._key(
                    self.key_config.voice_profile,
                    user_id=user_id,
                    profile_id=profile_id,
                ),
            )
            if raw:
                records.append(
                    VoiceProfileRecord.model_validate_json(raw),
                )
        return records

    async def delete_voice_profile(
        self,
        user_id: str,
        profile_id: str,
    ) -> bool:
        """Delete a voice profile record.

        删除音色档案记录（本体 + 索引）。
        """
        key = self._key(
            self.key_config.voice_profile,
            user_id=user_id,
            profile_id=profile_id,
        )
        index_key = self._key(
            self.key_config.voice_profile_index,
            user_id=user_id,
        )
        deleted = await self._client.delete(key)
        await self._client.srem(index_key, profile_id)
        return deleted > 0
