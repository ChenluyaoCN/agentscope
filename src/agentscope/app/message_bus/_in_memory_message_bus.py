# -*- coding: utf-8 -*-
"""In-memory message bus implementation.

纯内存的消息总线实现。

A pure-Python :class:`MessageBus` backed by :mod:`asyncio` primitives,
Python dicts and lists.  Designed for **single-process** use — local
development, unit tests, and examples that want to avoid a Redis
dependency.

基于 :mod:`asyncio` 原语、Python dict 和 list 的纯 Python
:class:`MessageBus` 实现。为**单进程**场景设计——本地开发、单元测试，
以及不想引入 Redis 依赖的示例。

.. note::

   **Not suitable for production multiprocess deployments.** All state
   lives inside the process; there is no persistence, no cross-process
   pub/sub, and the "distributed" lock is just an :class:`asyncio.Lock`.
   For real deployments use :class:`RedisMessageBus` (or another
   networked backend).

   **不适合生产环境的多进程部署。**所有状态都在进程内部；没有持久化、
   没有跨进程 pub/sub，"分布式"锁其实只是一个 :class:`asyncio.Lock`。
   真实部署请使用 :class:`RedisMessageBus`（或其他网络化后端）。
"""
from __future__ import annotations

import asyncio
import math
import time
from collections import defaultdict
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from copy import deepcopy
from typing import Callable, Self

from ._base import (
    MessageBus,
    RegisterSubscriptionBarrier,
    _stream_cursor_precedes,
)


class InMemoryMessageBus(
    MessageBus,
):  # pylint: disable=too-many-public-methods
    """In-memory implementation of :class:`MessageBus`.

    :class:`MessageBus` 的内存实现。

    Mapping of bus modes to in-memory structures:

    各总线模式到内存结构的映射：

    - **Mode A (drain queue)** — each key maps to
      ``(entry_id, payload)`` tuples. ``queue_push`` appends;
      ``queue_drain`` pops from the front (FIFO) and deletes the returned
      entries.
      模式 A（排空队列）：每个 key 对应一组 ``(entry_id, payload)``
      元组。``queue_push`` 追加；``queue_drain`` 从队头弹出（FIFO）
      并删除返回的条目。
    - **Mode C (replay log)** — same underlying list structure, but
      ``log_read`` is non-destructive.  ``log_trim`` removes entries
      in-place.
      模式 C（回放日志）：底层同样是 list，但 ``log_read`` 非破坏性；
      ``log_trim`` 原地删除条目。
    - **Mode D (transient broadcast)** — each channel keeps a set of
      :class:`asyncio.Queue` subscribers.  ``publish`` pushes to all
      currently-subscribed queues; ``subscribe`` yields from one.
      模式 D（瞬时广播）：每个频道维护一组 :class:`asyncio.Queue`
      订阅者。``publish`` 推给所有当前订阅队列；``subscribe`` 从
      其中一个 yield。
    - **Mode E (distributed lock)** — :class:`asyncio.Lock` per key,
      suitable only for single-process concurrency.
      模式 E（分布式锁）：每个 key 一个 :class:`asyncio.Lock`，
      只适用于单进程内的并发。
    - **Mode F (registry map)** — ``dict[str, dict[str, str]]``, one
      nested dict per namespace.
      模式 F（注册表映射）：``dict[str, dict[str, str]]``，每个命名
      空间一个嵌套 dict。

    Entry ids are monotonic ``"<seq>-0"`` strings (e.g. ``"1-0"``,
    ``"2-0"``, …).  They are **not** lexicographically sortable once
    the sequence exceeds single digits; comparison must parse the
    numeric prefix (as :meth:`log_read` does internally).

    条目 id 是单调递增的 ``"<seq>-0"`` 字符串（如 ``"1-0"``、
    ``"2-0"``……）。序号超过个位数后**不能**按字典序排序；比较必须
    解析数字前缀（:meth:`log_read` 内部就是这么做的）。
    """

    def __init__(self) -> None:
        """Initialise empty in-memory stores.

        初始化空的内存存储。"""
        # Global auto-increment counter for entry ids.
        # 条目 id 的全局自增计数器。
        self._seq: int = 0

        # Mode A — drain queues. Expiry belongs to the whole key, as in
        # Redis Streams, and is checked lazily on push, read, or drain.
        # 模式 A —— 排空队列。与 Redis Streams 一样，过期时间属于整个
        # key，在 push / read / drain 时惰性检查。
        self._queues: dict[str, list[tuple[str, dict]]] = defaultdict(list)
        self._queue_expires_at: dict[str, float] = {}

        # Mode C — replay logs: key -> [(entry_id, payload), ...]
        # 模式 C —— 回放日志：key -> [(entry_id, payload), ...]
        self._logs: dict[str, list[tuple[str, dict]]] = defaultdict(list)

        # Mode D — pub/sub: channel -> set of asyncio.Queue subscribers
        # 模式 D —— pub/sub：频道 -> asyncio.Queue 订阅者集合
        self._subscribers: dict[
            str,
            set[asyncio.Queue[dict | None]],
        ] = defaultdict(set)

        # Mode E — locks: key -> asyncio.Lock
        # 模式 E —— 锁：key -> asyncio.Lock
        self._locks: dict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
        # Track which key is currently held so is_locked() works.
        # key -> monotonic expiry deadline; ``acquire_lock`` has no
        # lease, so it stores infinity.
        # 记录当前哪些 key 被持有，使 is_locked() 可用。
        # key -> 单调时钟的过期时刻；``acquire_lock`` 没有租期，
        # 因此存的是无穷大。
        self._lock_holders: dict[str, float] = {}

        # Mode F — registry maps: namespace -> {field: value}
        # 模式 F —— 注册表映射：命名空间 -> {字段: 值}
        self._registries: dict[str, dict[str, str]] = defaultdict(dict)

    # ------------------------------------------------------------------
    # Lifecycle
    # 生命周期
    # ------------------------------------------------------------------

    async def __aenter__(self) -> Self:
        """No-op — nothing to open for in-memory transport.

        空操作——内存传输没有需要打开的资源。

        Returns:
            `Self`:
                The bus, ready for use.
                可直接使用的总线实例。
        """
        return self

    async def aclose(self) -> None:
        """Signal all open subscribers so their generators terminate.

        向所有打开的订阅者发送哨兵（None），让它们的生成器优雅终止。"""
        for subs in self._subscribers.values():
            for q in subs:
                q.put_nowait(None)
        self._subscribers.clear()

    # ------------------------------------------------------------------
    # Internal helpers
    # 内部辅助方法
    # ------------------------------------------------------------------

    def _next_id(self) -> str:
        """Return a monotonic ``"<seq>-0"`` id.

        返回单调递增的 ``"<seq>-0"`` id。

        The format matches Redis Stream entry ids so callers that parse
        ids (e.g. ``_exclusive_start``) keep working.

        格式与 Redis Stream entry id 一致，使解析 id 的调用方
        （如 ``_exclusive_start``）无需改动即可工作。

        Returns:
            `str`:
                A unique, monotonically increasing entry id.
                唯一且单调递增的条目 id。
        """
        self._seq += 1
        return f"{self._seq}-0"

    # ------------------------------------------------------------------
    # Mode A — drain queue
    # 模式 A —— 排空队列
    # ------------------------------------------------------------------

    def _drop_expired_queue(self, key: str, now: float) -> None:
        """Remove ``key`` if its queue lifetime has elapsed.

        若 ``key`` 的队列生命周期已到，则删除它。

        Args:
            key (`str`):
                Queue identifier.
                队列标识。
            now (`float`):
                Current monotonic time.
                当前单调时钟时间。
        """
        expires_at = self._queue_expires_at.get(key)
        if expires_at is not None and expires_at <= now:
            self._queues.pop(key, None)
            self._queue_expires_at.pop(key, None)

    async def queue_push(
        self,
        key: str,
        payload: dict,
        *,
        ttl_secs: int | None = None,
    ) -> str:
        """Append ``payload`` to the in-memory drain queue at ``key``.

        把 ``payload`` 追加到 ``key`` 对应的内存排空队列。

        When ``ttl_secs`` is set, refresh the whole queue's expiry.
        Expired queues are removed on the next push, read, or drain.

        设置 ``ttl_secs`` 时刷新整个队列的过期时间。已过期的队列在
        下一次 push / read / drain 时被清除。

        Args:
            key (`str`):
                Queue identifier.
                队列标识。
            payload (`dict`):
                JSON-serializable dict to enqueue.
                要入队的 JSON 可序列化 dict。
            ttl_secs (`int | None`, optional):
                Queue lifetime in seconds. ``None`` leaves the current
                expiry unchanged, if one exists.
                队列生命周期（秒）。``None`` 保持已有过期时间不变。

        Returns:
            `str`:
                The synthetic entry id assigned to this entry.
                分配给该条目的合成条目 id。
        """
        entry_id = self._next_id()
        now = time.monotonic()
        self._drop_expired_queue(key, now)
        if ttl_secs is not None and ttl_secs <= 0:
            await self.queue_delete(key)
            return entry_id
        self._queues[key].append((entry_id, deepcopy(payload)))
        if ttl_secs is not None:
            self._queue_expires_at[key] = now + ttl_secs
        return entry_id

    async def queue_drain(
        self,
        key: str,
        max_count: int = 100,
    ) -> list[tuple[str, dict]]:
        """Drain up to ``max_count`` entries from the queue at ``key``.

        从 ``key`` 队列排空至多 ``max_count`` 条消息。

        Returned entries are removed from the internal list.

        返回的条目会从内部 list 中移除。

        Args:
            key (`str`):
                Queue identifier.
                队列标识。
            max_count (`int`, defaults to ``100``):
                Maximum entries to return.
                返回的最大条数。

        Returns:
            `list[tuple[str, dict]]`:
                ``(entry_id, payload)`` pairs in arrival order.
                按到达顺序排列的 ``(entry_id, payload)`` 对。
        """
        self._drop_expired_queue(key, time.monotonic())
        q = self._queues.get(key)
        if not q:
            return []
        drained = q[:max_count]
        self._queues[key] = q[max_count:]
        return deepcopy(drained)

    async def queue_read(
        self,
        key: str,
        max_count: int = 100,
    ) -> list[tuple[str, dict]]:
        """Return queue entries without removing them.

        只读取队列条目而不删除。

        Args:
            key (`str`):
                Queue identifier.
                队列标识。
            max_count (`int`, defaults to ``100``):
                Maximum number of oldest-first entries to return.
                按最旧优先返回的最大条数。

        Returns:
            `list[tuple[str, dict]]`:
                Deep-copied ``(entry_id, payload)`` pairs.
                深拷贝后的 ``(entry_id, payload)`` 对。
        """
        self._drop_expired_queue(key, time.monotonic())
        return deepcopy(self._queues.get(key, [])[:max_count])

    async def queue_replace(
        self,
        key: str,
        payloads: list[dict],
    ) -> list[str]:
        """Replace a queue while preserving the supplied payload order.

        整体替换队列内容，保留传入的载荷顺序。

        Args:
            key (`str`):
                Queue identifier.
                队列标识。
            payloads (`list[dict]`):
                Complete replacement contents in oldest-first order.
                完整的替换内容，按最旧优先排列。

        Returns:
            `list[str]`:
                Fresh transport-level ids assigned to the new entries.
                分配给新条目的全新传输层 id。
        """
        entries = [
            (self._next_id(), deepcopy(payload)) for payload in payloads
        ]
        if entries:
            self._queues[key] = entries
        else:
            self._queues.pop(key, None)
        self._queue_expires_at.pop(key, None)
        return [entry_id for entry_id, _payload in entries]

    async def queue_remove_if(
        self,
        key: str,
        matches: list[dict[str, str]],
    ) -> bool:
        """Check all predicates and remove targets without yielding.

        校验全部谓词后删除目标条目，中途不让出事件循环（保证原子性）。"""
        self._drop_expired_queue(key, time.monotonic())
        entries = self._queues.get(key, [])
        selected: set[str] = set()
        for expected in matches:
            candidates = [
                entry_id
                for entry_id, payload in entries
                if all(
                    payload.get(name) == value
                    for name, value in expected.items()
                )
            ]
            if len(candidates) != 1 or candidates[0] in selected:
                return False
            selected.add(candidates[0])
        if selected:
            self._queues[key] = [
                entry for entry in entries if entry[0] not in selected
            ]
        return True

    async def queue_delete(self, key: str) -> None:
        """Delete the drain queue at ``key``.

        删除 ``key`` 对应的排空队列。

        Args:
            key (`str`):
                Queue identifier.
                队列标识。
        """
        self._queues.pop(key, None)
        self._queue_expires_at.pop(key, None)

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
                Log identifier.
                日志标识。
            payload (`dict`):
                JSON-serializable dict to append.
                要追加的 JSON 可序列化 dict。
            ttl_secs (`int | None`, optional):
                Ignored (no-op — in-memory does not expire keys).
                忽略（空操作——内存实现不支持 key 过期）。
            max_len (`int | None`, optional):
                If set, trim the log to approximately this many entries
                after appending.
                若设置，追加后把日志裁剪到约该条数。

        Returns:
            `str`:
                The entry id assigned to the new entry.
                分配给新条目的条目 id。
        """
        entry_id = self._next_id()
        log = self._logs[key]
        log.append((entry_id, payload))
        if max_len is not None and len(log) > max_len:
            del log[: len(log) - max_len]
        return entry_id

    async def log_append_with_previous(
        self,
        key: str,
        payload: dict,
        *,
        max_len: int,
    ) -> tuple[str, str | None]:
        """Capture the tail before appending and trimming the log.

        在追加并裁剪日志之前先捕获队尾 id（作为前驱）。"""
        log = self._logs.get(key)
        previous = log[-1][0] if log else ""
        entry_id = await self.log_append(key, payload, max_len=max_len)
        if type(self).log_append is InMemoryMessageBus.log_append:
            return entry_id, previous
        # An overridden append may yield. Only trust the observed adjacency.
        # 被覆盖的 append 可能让出事件循环（存在并发插入）。此时只相信
        # 实际观察到的相邻关系。
        log = self._logs.get(key)
        if log and len(log) >= 2 and log[-1][0] == entry_id:
            return entry_id, log[-2][0]
        return entry_id, None

    log_cursor_precedes = staticmethod(_stream_cursor_precedes)

    async def log_read(
        self,
        key: str,
        since: str | None = None,
        max_count: int = 100,
    ) -> list[tuple[str, dict]]:
        """Read up to ``max_count`` entries newer than ``since``.

        读取比 ``since`` 更新的至多 ``max_count`` 条记录。

        Reads are non-destructive.

        读取是非破坏性的。

        Args:
            key (`str`):
                Log identifier.
                日志标识。
            since (`str | None`, optional):
                Exclusive cursor — return entries whose id is strictly
                greater than ``since``.  ``None`` reads from the start.
                排他游标——只返回 id 严格大于 ``since`` 的条目。
                ``None`` 从头读起。
            max_count (`int`, defaults to ``100``):
                Maximum entries to return.
                返回的最大条数。

        Returns:
            `list[tuple[str, dict]]`:
                ``(entry_id, payload)`` pairs in append order.
                按追加顺序排列的 ``(entry_id, payload)`` 对。
        """
        log = self._logs.get(key)
        if not log:
            return []
        if since is None:
            return log[:max_count]
        # Find the first entry with id > since.  Entry ids are
        # "<seq>-0" strings; integer comparison on the seq prefix is
        # sufficient because our ids are monotonic.
        # 找到第一条 id > since 的记录。条目 id 是 "<seq>-0" 字符串；
        # 因为 id 单调递增，对 seq 前缀做整数比较就足够了。
        since_seq = int(since.split("-")[0])
        start = 0
        for i, (eid, _) in enumerate(log):
            if int(eid.split("-")[0]) > since_seq:
                start = i
                break
        else:
            # All entries are <= since.
            # 所有条目都 <= since，没有更新的内容。
            return []
        return log[start : start + max_count]

    async def log_trim(
        self,
        key: str,
        before_id: str | None = None,
    ) -> None:
        """Trim the replay log at ``key``.

        裁剪 ``key`` 对应的回放日志。

        Args:
            key (`str`):
                Log identifier.
                日志标识。
            before_id (`str | None`, optional):
                Drop all entries with id strictly older than this.
                ``None`` drops the entire log.
                删除 id 严格旧于该值的全部条目。``None`` 删除整个日志。
        """
        if before_id is None:
            self._logs.pop(key, None)
            return
        log = self._logs.get(key)
        if not log:
            return
        before_seq = int(before_id.split("-")[0])
        self._logs[key] = [
            (eid, p) for eid, p in log if int(eid.split("-")[0]) >= before_seq
        ]

    # ------------------------------------------------------------------
    # Mode D — transient broadcast
    # 模式 D —— 瞬时广播
    # ------------------------------------------------------------------

    async def publish(
        self,
        key: str,
        payload: dict,
    ) -> None:
        """Publish ``payload`` to all current subscribers of ``key``.

        把 ``payload`` 发布给 ``key`` 的所有当前订阅者。

        Args:
            key (`str`):
                Channel identifier.
                频道标识。
            payload (`dict`):
                JSON-serializable dict delivered to each subscriber.
                JSON 可序列化 dict，投递给每个订阅者。
        """
        for q in self._subscribers.get(key, set()):
            q.put_nowait(payload)

    async def subscribe(
        self,
        key: str,
        *,
        on_ready: Callable[[], None] | None = None,
        on_barrier: RegisterSubscriptionBarrier | None = None,
    ) -> AsyncGenerator[dict, None]:
        """Yield broadcast payloads for ``key`` until the consumer
        closes the generator.

        持续 yield ``key`` 频道的广播载荷，直到消费者关闭生成器。

        Args:
            key (`str`):
                Channel identifier.
                频道标识。
            on_ready (`Callable[[], None] | None`, optional):
                Called once after the subscription is established and
                before any payload is yielded.
                订阅建立后、任何载荷 yield 之前调用一次。
            on_barrier (optional):
                Register an ordered flush operation for this subscription.
                为本订阅注册一个保序的 flush 操作（等此前收到的消息
                全部 yield 完毕后才返回）。

        Yields:
            `dict`:
                Each payload from :meth:`publish`.
                每条来自 :meth:`publish` 的载荷。
        """
        q: asyncio.Queue[dict | None] = asyncio.Queue()
        self._subscribers[key].add(q)
        marker: dict = {}
        flushed = asyncio.Event()

        async def flush() -> None:
            flushed.clear()
            q.put_nowait(marker)
            await flushed.wait()

        try:
            if on_barrier is not None:
                on_barrier(flush)
            if on_ready is not None:
                on_ready()
            while True:
                item = await q.get()
                if item is None:
                    # Sentinel from aclose() — shut down gracefully.
                    # 来自 aclose() 的哨兵——优雅关闭。
                    break
                if item is marker:
                    flushed.set()
                    continue
                yield item
        finally:
            self._subscribers[key].discard(q)

    # ------------------------------------------------------------------
    # Mode E — distributed lock (process-local asyncio.Lock)
    # 模式 E —— 分布式锁（进程内 asyncio.Lock 模拟）
    # ------------------------------------------------------------------

    @asynccontextmanager
    async def acquire_lock(
        self,
        key: str,
        *,
        ttl_secs: int = 600,
    ) -> AsyncGenerator[None, None]:
        """Acquire a process-local mutex on ``key``.

        获取 ``key`` 上的进程内互斥锁。

        In-memory equivalent of a distributed lock.  ``ttl_secs`` is
        accepted for API compatibility but does **not** expire the lock
        automatically — the lock is held until the context exits.

        分布式锁的内存等价物。``ttl_secs`` 仅为 API 兼容而接受，
        **不会**让锁自动过期——锁一直持有到上下文退出为止。

        Args:
            key (`str`):
                Lock identifier.
                锁标识。
            ttl_secs (`int`, defaults to ``600``):
                Ignored (no automatic expiry).
                忽略（没有自动过期）。

        Yields:
            `None`: while the lock is held.
                持锁期间。
        """
        lock = self._locks[key]
        async with lock:
            self._lock_holders[key] = math.inf
            try:
                yield
            finally:
                self._lock_holders.pop(key, None)

    async def is_locked(self, key: str) -> bool:
        """Return whether ``key`` currently holds a lock.

        返回 ``key`` 当前是否被加锁。

        Args:
            key (`str`):
                Lock identifier.
                锁标识。

        Returns:
            `bool`:
                ``True`` if some coroutine holds the lock.
                有协程持有该锁则为 ``True``。
        """
        return self._lock_holders.get(key, 0.0) > time.monotonic()

    async def try_lock(self, key: str, *, ttl_secs: int = 600) -> bool:
        """Non-blocking claim on ``key``. See base.

        非阻塞地认领 ``key``。语义见基类。"""
        if self._lock_holders.get(key, 0.0) > time.monotonic():
            return False
        # The lease keeps a crashed holder from blocking the key
        # forever, the contract the Redis bus gets from SET NX EX.
        # 租期保证崩溃的持有者不会永久占住 key——这正是 Redis 总线
        # 通过 SET NX EX 获得的契约。
        self._lock_holders[key] = time.monotonic() + ttl_secs
        return True

    async def unlock(self, key: str) -> None:
        """Release a ``try_lock`` claim.

        释放 ``try_lock`` 的认领。"""
        self._lock_holders.pop(key, None)

    # ------------------------------------------------------------------
    # Mode F — registry map
    # 模式 F —— 注册表映射
    # ------------------------------------------------------------------

    async def registry_set(
        self,
        namespace: str,
        field: str,
        value: str,
        *,
        ttl_secs: int | None = None,
    ) -> None:
        """Set ``field`` to ``value`` in the registry at ``namespace``.

        把 ``namespace`` 注册表中的 ``field`` 设为 ``value``。

        ``ttl_secs`` is accepted for API compatibility but ignored.

        ``ttl_secs`` 仅为 API 兼容而接受，实际忽略。

        Args:
            namespace (`str`):
                Registry key.
                注册表 key。
            field (`str`):
                Field name.
                字段名。
            value (`str`):
                Value to store.
                要存储的值。
            ttl_secs (`int | None`, optional):
                Ignored (no TTL support).
                忽略（不支持 TTL）。
        """
        self._registries[namespace][field] = value

    async def registry_set_if(
        self,
        namespace: str,
        field: str,
        value: str,
        *,
        expected: str | None,
        ttl_secs: int | None = None,
    ) -> bool:
        """Compare-and-set one field; ``ttl_secs`` ignored. See base.

        对单个字段做比较并交换（CAS）；``ttl_secs`` 忽略。语义见基类。"""
        _ = ttl_secs
        if self._registries.get(namespace, {}).get(field) != expected:
            return False
        self._registries.setdefault(namespace, {})[field] = value
        return True

    async def registry_del_if(
        self,
        namespace: str,
        field: str,
        *,
        expected: str,
    ) -> bool:
        """Compare and delete without yielding between the two operations.

        比较后删除，两步之间不让出事件循环（保证原子性）。"""
        registry = self._registries.get(namespace, {})
        if registry.get(field) != expected:
            return False
        del registry[field]
        return True

    async def registry_pop(self, namespace: str, field: str) -> str | None:
        """Read and remove one field. See base.

        读取并删除一个字段（恰好消费一次）。语义见基类。"""
        return self._registries.get(namespace, {}).pop(field, None)

    async def registry_del(self, namespace: str, field: str) -> None:
        """Remove ``field`` from the registry at ``namespace``.

        从 ``namespace`` 注册表中删除 ``field``。

        Args:
            namespace (`str`):
                Registry key.
                注册表 key。
            field (`str`):
                Field to remove.
                要删除的字段。
        """
        reg = self._registries.get(namespace)
        if reg is not None:
            reg.pop(field, None)

    async def registry_exists(self, namespace: str, field: str) -> bool:
        """Return whether ``field`` exists in the registry at
        ``namespace``.

        返回 ``namespace`` 注册表中是否存在 ``field``。

        Args:
            namespace (`str`):
                Registry key.
                注册表 key。
            field (`str`):
                Field to check.
                要检查的字段。

        Returns:
            `bool`:
                ``True`` if the field is present.
                字段存在则为 ``True``。
        """
        return field in self._registries.get(namespace, {})

    async def registry_has_entries(self, namespace: str) -> bool:
        """Check for entries without copying the registry.

        检查是否有条目，但不拷贝整个注册表（比基类兜底实现高效）。"""
        return bool(self._registries.get(namespace))

    async def registry_getall(
        self,
        namespace: str,
    ) -> dict[str, str]:
        """Return all field-value pairs in the registry at
        ``namespace``.

        返回 ``namespace`` 注册表中的全部字段-值对。

        Args:
            namespace (`str`):
                Registry key.
                注册表 key。

        Returns:
            `dict[str, str]`:
                All entries (shallow copy). Empty dict when absent.
                全部条目（浅拷贝）。命名空间不存在时为空 dict。
        """
        return dict(self._registries.get(namespace, {}))

    async def registry_get(
        self,
        namespace: str,
        field: str,
    ) -> str | None:
        """Return a single field value from the registry at
        ``namespace``, or ``None`` if absent.

        返回 ``namespace`` 注册表中单个字段的值；不存在则为 ``None``。

        Args:
            namespace (`str`):
                Registry key.
                注册表 key。
            field (`str`):
                Field to retrieve.
                要读取的字段。

        Returns:
            `str | None`:
                The stored value, or ``None`` if missing.
                存储的值；缺失时为 ``None``。
        """
        return self._registries.get(namespace, {}).get(field)

    async def registry_get_many(
        self,
        namespace: str,
        fields: list[str],
    ) -> list[str | None]:
        """Read only the requested registry fields in their supplied order.

        按给定顺序只读取请求的注册表字段（缺失用 None 占位）。"""
        registry = self._registries.get(namespace, {})
        return [registry.get(field) for field in fields]

    async def registry_drop(self, namespace: str) -> None:
        """Delete the entire registry at ``namespace``.

        删除 ``namespace`` 对应的整个注册表。

        Args:
            namespace (`str`):
                Registry key to delete.
                要删除的注册表 key。
        """
        self._registries.pop(namespace, None)
