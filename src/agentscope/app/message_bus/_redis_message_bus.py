# -*- coding: utf-8 -*-
"""The Redis-backed message bus implementation.

基于 Redis 的消息总线实现（支持多进程/多节点生产部署）。
"""
import asyncio
import json
import uuid
from collections.abc import AsyncGenerator, Iterable
from contextlib import asynccontextmanager
from typing import Any, Callable, Self, TYPE_CHECKING

from ..._logging import logger
from ._base import (
    MessageBus,
    RegisterSubscriptionBarrier,
    _stream_cursor_precedes,
)

if TYPE_CHECKING:
    from redis.asyncio import ConnectionPool, Redis
else:
    ConnectionPool = Any
    Redis = Any

# Reads and removes a batch in one atomic step. Doing so in two
# round-trips lets competing consumers on the same key both read an
# entry before either deletes it, and each dispatch it (#1868).
# 在一个原子步骤里读取并删除一批条目。若拆成两次网络往返，同一 key
# 上的竞争消费者可能在对方删除前都读到同一条目，并各自派发一次
# （见 issue #1868）。
_QUEUE_DRAIN_LUA = """
local entries = redis.call('XRANGE', KEYS[1], '-', '+', 'COUNT', ARGV[1])
for _, entry in ipairs(entries) do
  redis.call('XDEL', KEYS[1], entry[1])
end
return entries
"""

# Return only the two IDs across the wire, never the previous audio payload.
# 网络上只回传两个 ID，绝不回传前一条的音频载荷（可能很大）。
_LOG_APPEND_WITH_PREVIOUS_LUA = """
local tail = redis.call('XREVRANGE', KEYS[1], '+', '-', 'COUNT', 1)
local id = redis.call('XADD', KEYS[1], 'MAXLEN', '~', ARGV[1],
                      '*', 'payload', ARGV[2])
return {id, tail[1] and tail[1][1] or ''}
"""


# Validate every target before deleting, preserving concurrent appends.
# 先校验全部目标再执行删除，保留并发追加进来的条目。
_QUEUE_REMOVE_IF_LUA = """
local matches = cjson.decode(ARGV[1])
local entries = redis.call('XRANGE', KEYS[1], '-', '+')
local payloads = {}
for index, entry in ipairs(entries) do
  for field = 1, #entry[2], 2 do
    if entry[2][field] == 'payload' then
      payloads[index] = cjson.decode(entry[2][field + 1])
    end
  end
end
local selected = {}
local used = {}
for _, expected in ipairs(matches) do
  local target = false
  for index, entry in ipairs(entries) do
    local payload = payloads[index]
    local matches_entry = payload ~= nil
    for field, value in pairs(expected) do
      if not payload or payload[field] ~= value then
        matches_entry = false
        break
      end
    end
    if matches_entry then
      if target or used[entry[1]] then return 0 end
      target = entry[1]
    end
  end
  if not target then return 0 end
  table.insert(selected, target)
  used[target] = true
end
for _, entry_id in ipairs(selected) do
  redis.call('XDEL', KEYS[1], entry_id)
end
return 1
"""


# Compare-and-set on one hash field, so a caller can write back a value
# it decided on earlier without holding a lock across the think time.
# 对单个 Hash 字段做比较并交换（CAS），调用方可以在思考决定新值之后
# 再写回，而无需在整个思考期间持锁。
_REGISTRY_SET_IF_LUA = """
local expected = ARGV[3]
if ARGV[5] == '1' then expected = false end
if redis.call('HGET', KEYS[1], ARGV[1]) ~= expected then return 0 end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
if tonumber(ARGV[4]) > 0 then redis.call('EXPIRE', KEYS[1], ARGV[4]) end
return 1
"""

# Read and remove in one step, so a value is consumed exactly once
# however many callers race for it.
# 一步完成读取并删除，无论多少调用方竞争，一个值都恰好被消费一次。
_REGISTRY_POP_LUA = """
local value = redis.call('HGET', KEYS[1], ARGV[1])
if value then redis.call('HDEL', KEYS[1], ARGV[1]) end
return value
"""

# 条件删除：仅当字段值仍等于预期值时才 HDEL（原子比较后删除）。
_REGISTRY_DEL_IF_LUA = """
if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
return redis.call('HDEL', KEYS[1], ARGV[1])
"""

# 锁释放：仅当 key 的值仍是自己的 ownership token 时才 DEL，
# 防止误删他人后来抢到的锁。
_LOCK_RELEASE_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
"""

# 锁续租：仅当仍持有自己的 token 时才刷新 TTL（原子比较后过期）。
_LOCK_RENEW_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('EXPIRE', KEYS[1], ARGV[2])
end
return 0
"""


class RedisMessageBus(MessageBus):  # pylint: disable=too-many-public-methods
    """Redis-backed implementation of :class:`MessageBus`.

    :class:`MessageBus` 的 Redis 实现。

    Mapping of bus modes to Redis primitives:

    各总线模式到 Redis 原语的映射：

    - **Mode A (drain queue)** uses a Redis Stream per key. ``XADD``
      appends a payload whose single field ``payload`` carries the
      JSON-serialised dict. ``queue_drain`` runs ``XRANGE`` and ``XDEL``
      in one Lua script, so an entry is handed to exactly one consumer
      however many drain the key concurrently. ``ttl_secs`` is
      enforced via ``EXPIRE`` after each push (sliding TTL).
      模式 A（排空队列）：每个 key 一个 Redis Stream。``XADD`` 追加
      条目，其唯一字段 ``payload`` 承载 JSON 序列化后的 dict。
      ``queue_drain`` 在一个 Lua 脚本里执行 ``XRANGE`` + ``XDEL``，
      无论多少消费者并发排空同一 key，每条都恰好交给一个消费者。
      ``ttl_secs`` 通过每次 push 后的 ``EXPIRE`` 实现（滑动 TTL）。
    - **Mode C (replay log)** also uses a Redis Stream, but never
      ``XDEL``s on read. Trimming happens via ``XADD … MAXLEN ~N``
      (approximate, for performance) on append, via the ``ttl_secs``
      ``EXPIRE`` on the whole key, or explicitly via
      :meth:`log_trim`. ``log_read`` uses ``XRANGE`` with an exclusive
      start id derived from ``since``.
      模式 C（回放日志）：同样用 Redis Stream，但读取从不 ``XDEL``。
      裁剪途径：追加时 ``XADD … MAXLEN ~N``（近似裁剪，换性能）、
      整个 key 的 ``ttl_secs`` ``EXPIRE``、或显式 :meth:`log_trim`。
      ``log_read`` 用 ``XRANGE``，起始 id 由 ``since`` 推导出排他区间。
    - **Mode D (transient broadcast)** rides Redis Pub/Sub. Wake-ups
      are best-effort: payloads published before a subscription exists
      are not delivered.
      模式 D（瞬时广播）：搭载 Redis Pub/Sub。唤醒是尽力而为的：
      订阅建立之前发布的载荷不会被投递。

    The bus owns its own connection pool by default; an external pool
    may be supplied for tests or for sharing a pool across services.

    总线默认自持连接池；也可以传入外部连接池，用于测试或在多个
    服务间共享。
    """

    def __init__(
        self,
        host: str = "localhost",
        port: int = 6379,
        db: int = 0,
        password: str | None = None,
        connection_pool: ConnectionPool | None = None,
        lock_cleanup_timeout_secs: float = 2.0,
        **kwargs: Any,
    ) -> None:
        """Store connection parameters; the actual pool is created in
        :meth:`__aenter__`.

        保存连接参数；真正的连接池在 :meth:`__aenter__` 中创建。

        Args:
            host (`str`, defaults to ``"localhost"``):
                Redis server host.
                Redis 服务器主机。
            port (`int`, defaults to ``6379``):
                Redis server port.
                Redis 服务器端口。
            db (`int`, defaults to ``0``):
                Redis logical database index.
                Redis 逻辑库编号。
            password (`str | None`, optional):
                Redis password if required by the server.
                服务器要求时的 Redis 密码。
            connection_pool (`ConnectionPool | None`, optional):
                An externally managed pool returning bytes or text.
                When provided the pool is used as-is and **not** closed by
                :meth:`aclose` — the caller retains ownership of its
                lifecycle. When omitted a pool is created from
                *host*/*port*/*db*/*password* on :meth:`__aenter__`
                and closed on :meth:`aclose`.
                外部管理的连接池（返回 bytes 或文本均可）。提供时
                原样使用且**不会**被 :meth:`aclose` 关闭——生命周期
                归调用方所有。省略时在 :meth:`__aenter__` 里根据
                host/port/db/password 创建，并在 :meth:`aclose` 关闭。
            lock_cleanup_timeout_secs (`float`, defaults to ``2.0``):
                Maximum cancellation cleanup wait before falling back to TTL.
                抢锁被取消后的清理最长等待时间，超时则回退到靠 TTL。
            **kwargs (`Any`):
                Extra keyword arguments forwarded to
                ``redis.asyncio.ConnectionPool`` when the pool is
                created internally (e.g. ``max_connections=20``,
                ``socket_timeout=5``).
                内部创建连接池时透传给 ``redis.asyncio.ConnectionPool``
                的额外关键字参数（如 ``max_connections=20``、
                ``socket_timeout=5``）。
        """
        if lock_cleanup_timeout_secs <= 0:
            raise ValueError("lock_cleanup_timeout_secs must be positive.")
        self._lock_cleanup_timeout_secs = lock_cleanup_timeout_secs
        self._lock_cleanup_tasks: set[asyncio.Task] = set()
        self._host = host
        self._port = port
        self._db = db
        self._password = password
        self._external_pool: ConnectionPool | None = connection_pool
        self._kwargs = kwargs

        # Populated in __aenter__; None until the context is entered.
        # 在 __aenter__ 中填充；进入上下文之前一直是 None。
        self._client: Redis | None = None
        self._owned_pool: ConnectionPool | None = None

    async def __aenter__(self) -> Self:
        """Create the connection pool and Redis client.

        创建连接池和 Redis 客户端。

        If an external pool was supplied at construction time it is
        used directly and its lifecycle remains the caller's
        responsibility. Otherwise, an internal pool is created from the
        stored host/port/db parameters and will be closed by
        :meth:`aclose`.

        若构造时提供了外部连接池则直接使用，其生命周期仍归调用方
        负责。否则根据保存的 host/port/db 参数创建内部池，并由
        :meth:`aclose` 关闭。

        Returns:
            `Self`:
                The bus, ready for use as an async context manager.
                可直接用于 async with 的总线实例。
        """
        try:
            import redis.asyncio as aioredis
        except ImportError as e:
            raise ImportError(
                "The 'redis' package is required for RedisMessageBus. "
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

        仅关闭内部创建的连接池。

        Externally supplied pools are left open — the caller owns them.

        外部提供的池保持打开——归调用方所有。
        """
        for task in tuple(self._lock_cleanup_tasks):
            task.cancel()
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
        """Exit the async context manager and release resources.

        退出异步上下文管理器并释放资源。

        Args:
            exc_type (`type[BaseException] | None`):
                Exception class raised inside the context, if any.
                上下文内抛出的异常类型（如有）。
            exc_value (`BaseException | None`):
                Exception instance raised inside the context, if any.
                上下文内抛出的异常实例（如有）。
            traceback (`Any`):
                Traceback associated with the exception, if any.
                异常对应的 traceback（如有）。
        """
        await self.aclose()

    def get_client(self) -> Redis:
        """Return the underlying Redis client.

        返回底层 Redis 客户端。

        Only valid inside the async context (between :meth:`__aenter__`
        and :meth:`aclose`).

        仅在异步上下文内（:meth:`__aenter__` 与 :meth:`aclose` 之间）有效。

        Returns:
            `Redis`:
                The asyncio Redis client instance.
                asyncio Redis 客户端实例。
        """
        return self._client

    # ------------------------------------------------------------------
    # Helpers
    # 辅助方法
    # ------------------------------------------------------------------

    def _text(self, value: str | bytes) -> str:
        """Decode a raw Redis reply using the client's encoding.

        用客户端自身的编码设置解码 Redis 原始回复（bytes → str）。"""
        if isinstance(value, bytes):
            return self._client.get_encoder().decode(value, force=True)
        return value

    def _stream_entries(
        self,
        entries: Iterable[tuple[str | bytes, dict]],
    ) -> list[tuple[str, dict]]:
        """Read bus payloads from Redis Stream field maps.

        从 Redis Stream 的字段映射中解出总线载荷（JSON 反序列化）。"""
        results = []
        for entry_id, fields in entries:
            raw = fields.get("payload", fields.get(b"payload"))
            if raw is not None:
                payload = json.loads(self._text(raw))
                results.append((self._text(entry_id), payload))
        return results

    @staticmethod
    def _exclusive_start(since: str | None) -> str:
        """Compute the exclusive start id for ``XRANGE`` given a cursor.

        根据游标计算 ``XRANGE`` 的排他起始 id。

        Redis Streams 6.2+ support the ``(`` prefix for exclusive
        ranges, so the simplest portable encoding of "after ``since``"
        is ``f"({since}"``. ``None`` resolves to ``"-"`` (the absolute
        minimum id).

        Redis Streams 6.2+ 支持 ``(`` 前缀表示排他区间，因此
        "在 ``since`` 之后"最简洁的可移植写法就是 ``f"({since}"``。
        ``None`` 解析为 ``"-"``（绝对最小 id）。

        Args:
            since (`str | None`):
                The previous cursor returned by :meth:`log_read`, or
                ``None`` to read from the beginning.
                上次 :meth:`log_read` 返回的游标；``None`` 从头读起。

        Returns:
            `str`:
                The start argument for ``XRANGE``.
                ``XRANGE`` 的起始参数。
        """
        if since is None:
            return "-"
        return f"({since}"

    # ------------------------------------------------------------------
    # Mode A — drain queue
    # 模式 A —— 排空队列
    # ------------------------------------------------------------------

    async def queue_push(
        self,
        key: str,
        payload: dict,
        *,
        ttl_secs: int | None = None,
    ) -> str:
        """Append ``payload`` to the drain queue at ``key``.

        把 ``payload`` 追加到 ``key`` 对应的排空队列。

        Args:
            key (`str`):
                Stream key for this drain queue.
                该排空队列的 Stream key。
            payload (`dict`):
                JSON-serializable dict; encoded into the ``payload``
                field of a Redis Stream entry.
                JSON 可序列化 dict；编码进 Redis Stream 条目的
                ``payload`` 字段。
            ttl_secs (`int | None`, optional):
                If set, refresh the key's expiry on every push
                (sliding TTL). ``None`` leaves an existing expiry
                unchanged; a new key has no expiry.
                若设置，每次 push 都刷新 key 的过期时间（滑动 TTL）。
                ``None`` 保持已有过期时间不变；新 key 不设过期。

        Returns:
            `str`:
                The Redis Stream entry id assigned by ``XADD``.
                ``XADD`` 分配的 Redis Stream entry id。
        """
        entry_id = await self._client.xadd(
            key,
            {"payload": json.dumps(payload, ensure_ascii=False)},
        )
        if ttl_secs is not None:
            await self._client.expire(key, ttl_secs)
        return self._text(entry_id)

    async def queue_drain(
        self,
        key: str,
        max_count: int = 100,
    ) -> list[tuple[str, dict]]:
        """Drain up to ``max_count`` entries from the queue at ``key``.

        从 ``key`` 队列排空至多 ``max_count`` 条消息。

        Implementation: ``XRANGE`` and ``XDEL`` of the returned ids run
        as one Lua script, so nothing else observes the entries between
        the read and their removal. Entries that arrive mid-script are
        not affected.

        实现：``XRANGE`` 与对返回 id 的 ``XDEL`` 在同一个 Lua 脚本里
        执行，读取到删除之间没有任何其他人能观察到这些条目。脚本
        执行途中新到达的条目不受影响。

        Args:
            key (`str`):
                Stream key for the drain queue.
                排空队列的 Stream key。
            max_count (`int`, defaults to ``100``):
                Maximum entries to return in one call.
                单次调用返回的最大条数。

        Returns:
            `list[tuple[str, dict]]`:
                ``(entry_id, payload)`` pairs in arrival order. Empty
                list when the queue is empty or absent.
                按到达顺序排列的 ``(entry_id, payload)`` 对。队列为空
                或不存在时返回空列表。
        """
        entries = await self._client.eval(_QUEUE_DRAIN_LUA, 1, key, max_count)

        # Lua returns each field map as alternating names and values.
        # Lua 返回的字段映射是"字段名、字段值"交替排列的扁平列表。
        return self._stream_entries(
            (entry_id, dict(zip(fields[::2], fields[1::2])))
            for entry_id, fields in entries
        )

    async def queue_read(
        self,
        key: str,
        max_count: int = 100,
    ) -> list[tuple[str, dict]]:
        """Return queue entries without deleting them.

        只读取队列条目而不删除。

        Args:
            key (`str`):
                Redis Stream key.
                Redis Stream key。
            max_count (`int`, defaults to ``100``):
                Maximum number of oldest-first entries to return.
                按最旧优先返回的最大条数。

        Returns:
            `list[tuple[str, dict]]`:
                Decoded ``(stream_entry_id, payload)`` pairs.
                解码后的 ``(stream_entry_id, payload)`` 对。
        """
        entries = await self._client.xrange(key, count=max_count)
        return self._stream_entries(entries)

    async def queue_replace(
        self,
        key: str,
        payloads: list[dict],
    ) -> list[str]:
        """Replace a Redis Stream queue in one transactional pipeline.

        在一个事务 pipeline（MULTI/EXEC）里整体替换 Redis Stream 队列。

        Args:
            key (`str`):
                Redis Stream key.
                Redis Stream key。
            payloads (`list[dict]`):
                Complete replacement contents in oldest-first order.
                完整的替换内容，按最旧优先排列。

        Returns:
            `list[str]`:
                Fresh Redis Stream ids assigned to the new entries.
                分配给新条目的全新 Redis Stream id。
        """
        async with self._client.pipeline(transaction=True) as pipe:
            pipe.delete(key)
            for payload in payloads:
                pipe.xadd(
                    key,
                    {"payload": json.dumps(payload, ensure_ascii=False)},
                )
            results = await pipe.execute()
        return [self._text(entry_id) for entry_id in results[1:]]

    async def queue_remove_if(
        self,
        key: str,
        matches: list[dict[str, str]],
    ) -> bool:
        """Check current payload fields and delete targets in one script.

        在一个 Lua 脚本里校验当前载荷字段并删除目标条目。"""
        if not matches:
            return True
        removed = await self._client.eval(
            _QUEUE_REMOVE_IF_LUA,
            1,
            key,
            json.dumps(matches, ensure_ascii=False),
        )
        return bool(removed)

    async def queue_delete(self, key: str) -> None:
        """Delete the drain queue at ``key``.

        删除 ``key`` 对应的排空队列。

        Args:
            key (`str`):
                Stream key for the drain queue. ``DEL`` is a no-op
                when the key does not exist.
                排空队列的 Stream key。key 不存在时 ``DEL`` 为空操作。
        """
        await self._client.delete(key)

    # ------------------------------------------------------------------
    # Mode C — replay log
    # 模式 C —— 回放日志
    # ------------------------------------------------------------------

    async def log_append(
        self,
        key: str,
        payload: dict,
        *,
        ttl_secs: int | None = None,
        max_len: int | None = None,
    ) -> str:
        """Append ``payload`` to the replay log at ``key``.

        把 ``payload`` 追加到 ``key`` 对应的回放日志。

        Args:
            key (`str`):
                Stream key for this replay log.
                该回放日志的 Stream key。
            payload (`dict`):
                JSON-serializable dict; encoded into the ``payload``
                field of a Redis Stream entry.
                JSON 可序列化 dict；编码进 Redis Stream 条目的
                ``payload`` 字段。
            ttl_secs (`int | None`, optional):
                If set, refresh the key's expiry on every append
                (sliding TTL). ``None`` means no TTL.
                若设置，每次追加都刷新 key 过期时间（滑动 TTL）。
                ``None`` 表示不设 TTL。
            max_len (`int | None`, optional):
                If set, cap the log at approximately this many entries
                using ``XADD MAXLEN ~N``. The cap is approximate so
                Redis can use its O(1) trim-by-radix-tree-node mode.
                ``None`` means no cap.
                若设置，用 ``XADD MAXLEN ~N`` 把日志限制在约该条数。
                上限取近似值，使 Redis 能用按 radix-tree 节点整块
                裁剪的 O(1) 模式。``None`` 表示不设上限。

        Returns:
            `str`:
                The Redis Stream entry id, suitable as a cursor for
                later :meth:`log_read` calls.
                Redis Stream entry id，可作为后续 :meth:`log_read`
                的游标。
        """
        kwargs: dict[str, Any] = {}
        if max_len is not None:
            kwargs["maxlen"] = max_len
            kwargs["approximate"] = True
        entry_id = await self._client.xadd(
            key,
            {"payload": json.dumps(payload, ensure_ascii=False)},
            **kwargs,
        )
        if ttl_secs is not None:
            await self._client.expire(key, ttl_secs)
        return self._text(entry_id)

    async def log_append_with_previous(
        self,
        key: str,
        payload: dict,
        *,
        max_len: int,
    ) -> tuple[str, str | None]:
        """Append and identify the previous entry in the same Redis call.

        在同一次 Redis 调用（Lua 脚本）里完成追加并确定前驱条目 id。"""
        if type(self).log_append is not RedisMessageBus.log_append:
            return await super().log_append_with_previous(
                key,
                payload,
                max_len=max_len,
            )
        entry_id, previous = await self._client.eval(
            _LOG_APPEND_WITH_PREVIOUS_LUA,
            1,
            key,
            max_len,
            json.dumps(payload, ensure_ascii=False),
        )
        return self._text(entry_id), self._text(previous)

    log_cursor_precedes = staticmethod(_stream_cursor_precedes)

    async def log_read(
        self,
        key: str,
        since: str | None = None,
        max_count: int = 100,
    ) -> list[tuple[str, dict]]:
        """Read up to ``max_count`` entries newer than ``since``.

        读取比 ``since`` 更新的至多 ``max_count`` 条记录。

        Args:
            key (`str`):
                Stream key for the replay log.
                回放日志的 Stream key。
            since (`str | None`, optional):
                Exclusive cursor — return entries strictly newer than
                this id (typically the last id from a previous read).
                ``None`` reads from the beginning.
                排他游标——只返回严格新于该 id 的条目（通常是上次
                读取的最后一个 id）。``None`` 从头读起。
            max_count (`int`, defaults to ``100``):
                Maximum entries to return.
                返回的最大条数。

        Returns:
            `list[tuple[str, dict]]`:
                ``(entry_id, payload)`` pairs in append order.
                按追加顺序排列的 ``(entry_id, payload)`` 对。
        """
        start = self._exclusive_start(since)
        entries = await self._client.xrange(
            key,
            min=start,
            count=max_count,
        )
        return self._stream_entries(entries)

    async def log_trim(
        self,
        key: str,
        before_id: str | None = None,
    ) -> None:
        """Trim the replay log at ``key``.

        裁剪 ``key`` 对应的回放日志。

        Args:
            key (`str`):
                Stream key for the replay log.
                回放日志的 Stream key。
            before_id (`str | None`, optional):
                Drop all entries with id strictly older than this.
                ``None`` deletes the entire key.
                删除 id 严格旧于该值的全部条目。``None`` 删除整个 key。
        """
        if before_id is None:
            await self._client.delete(key)
            return
        # Approximate trimming can leave entries older than the cursor.
        # 追加时的近似裁剪可能残留旧于游标的条目，所以这里用精确裁剪。
        await self._client.xtrim(
            key,
            minid=before_id,
            approximate=False,
        )

    # ------------------------------------------------------------------
    # Mode F — registry map (hash-keyed namespace)
    # 模式 F —— 注册表映射（Redis Hash 命名空间）
    # ------------------------------------------------------------------

    async def registry_set(
        self,
        namespace: str,
        field: str,
        value: str,
        *,
        ttl_secs: int | None = None,
    ) -> None:
        """Set ``field`` in the Redis Hash at ``namespace``.

        设置 ``namespace`` 对应 Redis Hash 中的 ``field``。

        Args:
            namespace (`str`):
                Hash key.
                Hash key。
            field (`str`):
                Hash field.
                Hash 字段。
            value (`str`):
                Value to store.
                要存储的值。
            ttl_secs (`int | None`, optional):
                Refresh the key's expiry (sliding TTL).
                刷新 key 的过期时间（滑动 TTL）。
        """
        await self._client.hset(namespace, field, value)
        if ttl_secs is not None:
            await self._client.expire(namespace, ttl_secs)

    async def registry_set_if(
        self,
        namespace: str,
        field: str,
        value: str,
        *,
        expected: str | None,
        ttl_secs: int | None = None,
    ) -> bool:
        """Compare-and-set one Hash field via Lua. See base.

        通过 Lua 对单个 Hash 字段做 CAS。语义见基类。"""
        written = await self._client.eval(
            _REGISTRY_SET_IF_LUA,
            1,
            namespace,
            field,
            value,
            expected if expected is not None else "",
            ttl_secs or 0,
            int(expected is None),
        )
        return bool(written)

    async def registry_del_if(
        self,
        namespace: str,
        field: str,
        *,
        expected: str,
    ) -> bool:
        """Compare and delete one Hash field in a single Lua operation.

        在单个 Lua 操作里比较并删除一个 Hash 字段。"""
        deleted = await self._client.eval(
            _REGISTRY_DEL_IF_LUA,
            1,
            namespace,
            field,
            expected,
        )
        return bool(deleted)

    async def registry_pop(self, namespace: str, field: str) -> str | None:
        """``HGET`` + ``HDEL`` as one Lua step. See base.

        ``HGET`` + ``HDEL`` 合并为一个 Lua 步骤（读删一体）。见基类。"""
        value = await self._client.eval(
            _REGISTRY_POP_LUA,
            1,
            namespace,
            field,
        )
        return self._text(value) if value is not None else None

    async def registry_del(self, namespace: str, field: str) -> None:
        """Remove ``field`` from the Redis Hash at ``namespace``.

        从 ``namespace`` 对应的 Redis Hash 中删除 ``field``。

        Args:
            namespace (`str`):
                Hash key.
                Hash key。
            field (`str`):
                Hash field to remove.
                要删除的 Hash 字段。
        """
        await self._client.hdel(namespace, field)

    async def registry_exists(self, namespace: str, field: str) -> bool:
        """Return whether ``field`` exists in the Hash at ``namespace``.

        返回 ``namespace`` Hash 中是否存在 ``field``。

        Args:
            namespace (`str`):
                Hash key.
                Hash key。
            field (`str`):
                Hash field to check.
                要检查的 Hash 字段。

        Returns:
            `bool`:
                ``True`` if the field exists.
                字段存在则为 ``True``。
        """
        return bool(await self._client.hexists(namespace, field))

    async def registry_has_entries(self, namespace: str) -> bool:
        """Check for entries without fetching hash fields or values.

        用 HLEN 检查是否有条目，不拉取任何字段名或值（省带宽）。"""
        return bool(await self._client.hlen(namespace))

    async def registry_getall(
        self,
        namespace: str,
    ) -> dict[str, str]:
        """Return all field-value pairs from the Hash at ``namespace``.

        返回 ``namespace`` Hash 中的全部字段-值对。

        Args:
            namespace (`str`):
                Hash key.
                Hash key。

        Returns:
            `dict[str, str]`:
                All entries. Empty dict when the key is absent.
                全部条目。key 不存在时为空 dict。
        """
        values = await self._client.hgetall(namespace)
        return {
            self._text(field): self._text(value)
            for field, value in values.items()
        }

    async def registry_get(
        self,
        namespace: str,
        field: str,
    ) -> str | None:
        """Return a single field value from the Hash at ``namespace``.

        返回 ``namespace`` Hash 中单个字段的值。

        Args:
            namespace (`str`):
                Hash key.
                Hash key。
            field (`str`):
                Field to retrieve.
                要读取的字段。

        Returns:
            `str | None`:
                The stored value, or ``None`` if absent.
                存储的值；不存在时为 ``None``。
        """
        value = await self._client.hget(namespace, field)
        return self._text(value) if value is not None else None

    async def registry_get_many(
        self,
        namespace: str,
        fields: list[str],
    ) -> list[str | None]:
        """Read only the requested registry fields in their supplied order.

        用 HMGET 按给定顺序批量读取请求的字段（缺失用 None 占位）。"""
        if not fields:
            return []
        values = await self._client.hmget(namespace, fields)
        return [
            self._text(value) if value is not None else None
            for value in values
        ]

    async def registry_drop(self, namespace: str) -> None:
        """Delete the entire Hash at ``namespace``.

        删除 ``namespace`` 对应的整个 Hash。

        Args:
            namespace (`str`):
                Hash key to delete.
                要删除的 Hash key。
        """
        await self._client.delete(namespace)

    # ------------------------------------------------------------------
    # Mode D — transient broadcast
    # 模式 D —— 瞬时广播
    # ------------------------------------------------------------------

    # Poll interval for the pub/sub read loop. Bounding each read keeps
    # long-lived idle subscriptions resilient: an idle ``socket_timeout``
    # read (raised when the connection defines one, or when the server
    # drops idle connections) surfaces as a benign per-poll timeout that
    # we ignore, instead of a fatal error that tears down the generator.
    # pub/sub 读取循环的轮询间隔。给每次读取设上界，让长期空闲的订阅
    # 保持健壮：空闲导致的 ``socket_timeout``（连接自带超时设置、或
    # 服务器主动断开空闲连接时触发）只表现为一次良性的单轮超时，
    # 被忽略掉，而不是让整个生成器崩掉的致命错误。
    _SUBSCRIBE_POLL_TIMEOUT_SECS = 1.0
    _BARRIER_ATTEMPT_TIMEOUT_SECS = 5.0

    async def publish(
        self,
        key: str,
        payload: dict,
    ) -> None:
        """Publish ``payload`` on the broadcast channel ``key``.

        在广播频道 ``key`` 上发布 ``payload``。

        Args:
            key (`str`):
                Pub/Sub channel name.
                Pub/Sub 频道名。
            payload (`dict`):
                JSON-serializable dict; encoded as the channel
                message body.
                JSON 可序列化 dict；编码为频道消息体。
        """
        await self._client.publish(
            key,
            json.dumps(payload, ensure_ascii=False),
        )

    async def subscribe(
        self,
        key: str,
        *,
        on_ready: Callable[[], None] | None = None,
        on_barrier: RegisterSubscriptionBarrier | None = None,
    ) -> AsyncGenerator[dict, None]:
        """Yield broadcast payloads on ``key`` until the consumer
        closes the generator.

        持续 yield ``key`` 频道的广播载荷，直到消费者关闭生成器。

        Args:
            key (`str`):
                Pub/Sub channel name.
                Pub/Sub 频道名。
            on_ready (`Callable[[], None] | None`, optional):
                Called once after ``SUBSCRIBE`` has been issued (and
                before any payload is yielded). Lets callers block on
                a "subscription is live" event so they can publish
                immediately after starting a subscriber without losing
                the first message to a SUBSCRIBE/PUBLISH race.
                在 ``SUBSCRIBE`` 发出后（且任何载荷 yield 之前）调用
                一次。让调用方能阻塞等待"订阅已生效"事件，从而在启动
                订阅者后立即 publish 也不会因 SUBSCRIBE/PUBLISH 竞态
                丢掉第一条消息。
            on_barrier (optional):
                Register an ordered flush operation for this subscription.
                为本订阅注册一个保序的 flush 操作。

        Yields:
            `dict`:
                Each payload originally passed to :meth:`publish`.
                每条最初传给 :meth:`publish` 的载荷。
        """
        from redis import exceptions as redis_exceptions

        pubsub = self._client.pubsub()
        flushed = asyncio.Event()
        marker = ""

        async def flush() -> None:
            nonlocal marker
            for _ in range(3):
                marker = uuid.uuid4().hex
                flushed.clear()
                try:
                    async with asyncio.timeout(
                        self._BARRIER_ATTEMPT_TIMEOUT_SECS,
                    ):
                        await pubsub.ping(marker)
                        await flushed.wait()
                    return
                except asyncio.TimeoutError:
                    continue
            raise TimeoutError("Redis subscription barrier timed out.")

        try:
            await pubsub.subscribe(key)
            if on_barrier is not None:
                on_barrier(flush)
            if on_ready is not None:
                on_ready()
            while True:
                try:
                    response = await pubsub.parse_response(
                        block=False,
                        timeout=self._SUBSCRIBE_POLL_TIMEOUT_SECS,
                    )
                except redis_exceptions.TimeoutError:
                    # Idle read timeout (e.g. the connection defines a
                    # ``socket_timeout`` or the server drops idle
                    # connections). No message arrived in this window;
                    # keep listening rather than crashing the loop.
                    # 空闲读超时（如连接定义了 ``socket_timeout``，或
                    # 服务器断开空闲连接）。本窗口内没有消息到达；
                    # 继续监听，而不是让循环崩溃。
                    continue
                if response is None:
                    continue
                # RESP3 returns the PING payload as a scalar. Normalize it
                # before redis-py can discard a decoded string as an ack.
                # RESP3 协议把 PING 载荷作为标量返回。先归一化成
                # ["pong", payload]，免得 redis-py 把解码后的字符串
                # 当作 ack 丢弃。
                if isinstance(response, (str, bytes)):
                    response = ["pong", response]
                message = await pubsub.handle_message(
                    response,
                    ignore_subscribe_messages=True,
                )
                if message is None:
                    continue
                if message.get("type") == "pong" and message.get("data") in (
                    marker,
                    marker.encode(),
                ):
                    flushed.set()
                    continue
                if message.get("type") != "message":
                    # Skip ``subscribe`` ack and similar control frames.
                    # 跳过 ``subscribe`` 确认帧等控制消息。
                    continue
                data = message.get("data")
                if data is None:
                    continue
                yield json.loads(self._text(data))
        finally:
            # Closing drops the subscription and returns the connection to
            # the pool; shield it so a cancelled consumer cannot leak it.
            # 关闭会撤销订阅并把连接归还连接池；用 shield 保护，
            # 防止消费者被取消时泄漏连接。
            await asyncio.shield(pubsub.aclose())

    # ------------------------------------------------------------------
    # Mode E — distributed lock
    # 模式 E —— 分布式锁
    # ------------------------------------------------------------------

    # Poll interval while waiting for a contested lock.
    # 等待被他人持有的锁时的轮询间隔。
    _LOCK_RETRY_DELAY_SECS = 0.1

    async def _resolve_cancelled_acquisition(
        self,
        key: str,
        token: str,
        attempt: asyncio.Task,
    ) -> None:
        """Resolve an ambiguous SET within an absolute cleanup deadline.

        在一个绝对清理截止时间内，解决"结果不明的 SET"：抢锁请求被
        取消时，SET 可能已在服务端提交，需要确认并按 token 释放。"""
        client = self._client

        async def resolve_and_release() -> None:
            try:
                await attempt
            except Exception:
                # A failed response may still represent a committed SET.
                # 响应失败不代表 SET 没提交——仍可能已写入成功。
                pass
            await client.eval(_LOCK_RELEASE_LUA, 1, key, token)

        def observed(task: asyncio.Task) -> None:
            self._lock_cleanup_tasks.discard(task)
            if not task.cancelled():
                task.exception()

        cleanup = asyncio.create_task(resolve_and_release())
        for task in (attempt, cleanup):
            self._lock_cleanup_tasks.add(task)
            task.add_done_callback(observed)
        deadline = (
            asyncio.get_running_loop().time() + self._lock_cleanup_timeout_secs
        )
        while not cleanup.done():
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                # Cancelling the Redis request disconnects its in-use socket.
                # Do not wait indefinitely for cleanup of a broken transport.
                # 取消 Redis 请求会断开其正在使用的 socket。
                # 不要为已损坏传输的清理无限等待——超时即放弃，靠 TTL。
                cleanup.cancel()
                attempt.cancel()
                logger.warning(
                    "Lock acquisition cleanup timed out for %s; "
                    "relying on TTL.",
                    key,
                )
                return
            try:
                await asyncio.wait({cleanup}, timeout=remaining)
            except asyncio.CancelledError:
                # Further cancellation never resets the absolute deadline.
                # 后续的再次取消绝不重置这个绝对截止时间。
                continue
        if not cleanup.cancelled() and cleanup.exception() is not None:
            logger.warning("Lock cleanup failed for %s; relying on TTL.", key)

    @asynccontextmanager
    async def acquire_lock(
        self,
        key: str,
        *,
        ttl_secs: int = 600,
    ) -> AsyncGenerator[None, None]:
        """Acquire ``key`` as a distributed mutex.

        把 ``key`` 作为分布式互斥锁获取。

        Implementation:

        实现要点：

        - ``SET key <random-token> NX EX ttl_secs`` to claim the
          lock atomically. Retries every
          ``_LOCK_RETRY_DELAY_SECS`` until acquired.
          用 ``SET key <随机token> NX EX ttl_secs`` 原子抢锁；
          每隔 ``_LOCK_RETRY_DELAY_SECS`` 重试直到成功。
        - A heartbeat task renews the TTL every ``ttl_secs / 2``
          seconds while the body runs, so a long-running holder
          does not lose the lease.
          锁体运行期间，心跳任务每 ``ttl_secs / 2`` 秒续租一次 TTL，
          长时间运行的持有者不会丢租约。
        - Renewal and release compare the ownership token atomically.
          续租和释放都原子地比对 ownership token（防误操作他人的锁）。
        - Acquisition cancellation resolves an outstanding SET and releases
          its token within the configured cleanup deadline. If Redis remains
          unavailable, cancelled client tasks are observed and TTL is the
          final fallback. Cleanup never waits indefinitely.
          抢锁被取消时，在配置的清理截止时间内解决悬而未决的 SET
          并释放自己的 token。若 Redis 持续不可用，被取消的客户端
          任务会被观察处理，TTL 是最终兜底。清理绝不无限等待。

        Args:
            key (`str`):
                Lock identifier.
                锁标识。
            ttl_secs (`int`, defaults to ``600``):
                Lease duration; auto-renewed via heartbeat.
                租期；由心跳自动续租。

        Yields:
            `None`: while the lock is held.
                持锁期间。
        """
        token = uuid.uuid4().hex
        # Acquire (poll until success).
        # 抢锁（轮询直到成功）。
        while True:
            attempt = asyncio.create_task(
                self._client.set(key, token, nx=True, ex=ttl_secs),
            )
            try:
                ok = await asyncio.shield(attempt)
            except asyncio.CancelledError:
                await self._resolve_cancelled_acquisition(key, token, attempt)
                raise
            if ok:
                break
            await asyncio.sleep(self._LOCK_RETRY_DELAY_SECS)

        # Heartbeat: renew TTL every ttl/2 seconds.
        # 心跳：每 ttl/2 秒续租一次 TTL。
        async def _heartbeat() -> None:
            while True:
                await asyncio.sleep(max(1.0, ttl_secs / 2))
                await self._client.eval(
                    _LOCK_RENEW_LUA,
                    1,
                    key,
                    token,
                    ttl_secs,
                )

        hb_task = asyncio.create_task(
            _heartbeat(),
            name=f"lock-heartbeat:{key}",
        )

        try:
            yield
        finally:
            hb_task.cancel()
            try:
                await hb_task
            except (asyncio.CancelledError, Exception):
                pass
            # Release: only delete if the value still matches our
            # token. Failures are swallowed (the lease may have
            # expired naturally, in which case there is nothing to
            # do).
            # 释放：仅当值仍等于自己的 token 时才删除。失败被吞掉
            # （租约可能已自然过期，此时本来就无事可做）。
            try:
                await self._client.eval(_LOCK_RELEASE_LUA, 1, key, token)
            except Exception:  # pylint: disable=broad-except
                pass

    async def is_locked(self, key: str) -> bool:
        """Return whether ``key`` currently holds a lock.

        返回 ``key`` 当前是否被加锁。

        Args:
            key (`str`):
                Lock identifier.
                锁标识。

        Returns:
            `bool`:
                ``True`` if Redis has a value at this key.
                Redis 中该 key 有值即为 ``True``。
        """
        result = await self._client.exists(key)
        return bool(result)

    async def try_lock(self, key: str, *, ttl_secs: int = 600) -> bool:
        """Non-blocking claim via ``SET key NX EX``. See base.

        通过 ``SET key NX EX`` 非阻塞认领。语义见基类。"""
        return bool(
            await self._client.set(key, "1", nx=True, ex=ttl_secs),
        )

    async def unlock(self, key: str) -> None:
        """Release a ``try_lock`` claim (best-effort ``DEL``).

        释放 ``try_lock`` 的认领（尽力而为的 ``DEL``）。"""
        await self._client.delete(key)
