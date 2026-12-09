# -*- coding: utf-8 -*-
"""The message bus abstract base class.

消息总线抽象基类。

The message bus is the *live* transport layer used to coordinate work
across sessions and processes. It is intentionally separate from
:class:`StorageBase`, which owns *persistent* records: storage may live
on a relational database while the bus stays on a push-capable backend
(Redis, NATS, …) where waking idle consumers and fanning out events is
cheap.

消息总线是用于跨会话、跨进程协调工作的*实时*传输层。它与持有
*持久化*记录的 :class:`StorageBase` 刻意分离：存储可以放在关系型
数据库上，而总线放在支持推送的后端（Redis、NATS 等）上——在那里
唤醒空闲消费者和扇出事件的代价很低。

The interface is grouped by **consumption semantics** — i.e. how a
payload's lifetime ends — rather than by business use case. Callers map
their own concepts (agent inbox, session SSE replay, idle wake-up, …)
onto the right mode plus a key naming convention they own.

接口按**消费语义**分组——即一条载荷的生命周期如何结束——而不是按
业务场景。调用方把自己的概念（agent 收件箱、会话 SSE 回放、空闲
唤醒等）映射到合适的模式，加上自己掌握的 key 命名约定。

Three orthogonal modes are exposed:

对外暴露三种正交的消息模式：

============================  ===========================================
Mode A — drain queue          Mode C — replay log
``queue_push`` /              ``log_append`` /
``queue_drain``               ``log_read`` / ``log_trim``

Single-consumer, ack-on-read. Multi-consumer, externally bounded.
Each entry returned at most       Each reader tracks its own cursor;
once; storage drops it the        entries persist until trimmed,
moment it is read. TTL bounds     ``max_len`` truncates from the head,
orphaned data when the consumer   or TTL expires the whole key.
disappears.

模式 A —— 排空队列：           模式 C —— 回放日志：
单消费者，读到即确认删除。      多消费者，生命周期由外部限定。
每条至多返回一次；读取的        每个读者自行跟踪游标；条目保留
瞬间即从存储中删除。消费者      到被裁剪为止；``max_len`` 从头
消失时由 TTL 兜底清理孤儿数据。 截断，或 TTL 让整个 key 过期。
============================  ===========================================

Mode D — transient broadcast: ``publish`` / ``subscribe``. Fire-and-forget
pub/sub; only currently-subscribed listeners receive a payload, no
history. Use for wake-up signals where missed-while-offline is fine.

模式 D —— 瞬时广播：``publish`` / ``subscribe``。即发即弃的 pub/sub；
只有当前已订阅的监听者能收到载荷，不保留历史。适用于"离线错过也
没关系"的唤醒信号。

Counted broadcast (one entry consumed by N distinct readers) is
intentionally not exposed as a primitive: in practice it requires
consumer-group coordination (Redis Streams' XREADGROUP/XACK semantics)
and adds substantial state. Producers wanting "fan out to N members"
should fan out at write time — push one entry per recipient inbox using
Mode A. The bus stays simple; deduplication is the producer's
responsibility.

"计数广播"（一条消息被 N 个不同读者各消费一次）刻意不作为原语
暴露：实践中它需要消费者组协调（Redis Streams 的 XREADGROUP/XACK
语义），会引入大量状态。想要"扇出给 N 个成员"的生产者应在写入端
扇出——用模式 A 给每个收件人的收件箱各 push 一条。总线保持简单；
去重是生产者的责任。
"""
import asyncio
import json
from abc import ABC, abstractmethod
from collections.abc import AsyncGenerator, Awaitable
from contextlib import AsyncExitStack, asynccontextmanager
from typing import Any, Callable, Self

from typing_extensions import deprecated

from ._keys import MessageBusKeys


# Register a coroutine that waits for previously received broadcasts to be
# yielded to this subscriber. Each subscription has one sequential caller.
# 注册一个协程：等待"此前已收到的广播"全部 yield 给本订阅者后才返回。
# 每个订阅只有一个顺序调用者。
RegisterSubscriptionBarrier = Callable[[Callable[[], Awaitable[None]]], None]


def session_event_payload(notification: dict) -> dict:
    """Strip replay cursors before delivering a live event to a client.

    把实时事件投递给客户端之前，剥离其中的回放游标字段
    （``_entry_id`` / ``_previous_entry_id``）。"""
    return {
        k: v
        for k, v in notification.items()
        if k not in ("_entry_id", "_previous_entry_id")
    }


def _stream_cursor_precedes(left: str, right: str) -> bool | None:
    """Compare native Redis-style stream IDs, if both use that format.

    当两个游标都是 Redis 风格的 Stream ID（``毫秒-序号``）时按数值
    比较先后；格式不符则返回 None（无法判定）。"""
    try:
        return tuple(map(int, left.split("-"))) < tuple(
            map(int, right.split("-")),
        )
    except ValueError:
        return None


class MessageBus(ABC):  # pylint: disable=too-many-public-methods
    """Abstract base class for live message transport.

    实时消息传输的抽象基类。

    Implementations expose three consumption modes (drain queue, replay
    log, transient broadcast) over arbitrary string keys and JSON-style
    dict payloads. Callers own key naming and payload schemas.

    实现类在任意字符串 key 和 JSON 风格的 dict 载荷之上暴露三种消费
    模式（排空队列、回放日志、瞬时广播），另有分布式锁与注册表原语。
    key 命名和载荷 schema 由调用方负责。
    """

    async def __aenter__(self) -> Self:
        """Open underlying transport resources (connection pools, …).

        打开底层传输资源（连接池等）。

        Returns:
            `Self`:
                The bus instance, for use as an async context manager.
                总线实例本身，支持 async with 上下文管理用法。
        """
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: Any,
    ) -> None:
        """Release transport resources on context exit.

        退出上下文时释放传输资源。

        Args:
            exc_type (`type[BaseException] | None`):
                The exception class raised inside the context, if any.
                上下文内抛出的异常类型（如有）。
            exc_value (`BaseException | None`):
                The exception instance raised inside the context, if any.
                上下文内抛出的异常实例（如有）。
            traceback (`Any`):
                The traceback associated with the exception, if any.
                异常对应的 traceback（如有）。
        """
        await self.aclose()

    async def aclose(self) -> None:
        """Release underlying transport resources. Default is a no-op.

        释放底层传输资源。默认实现为空操作。"""

    # ------------------------------------------------------------------
    # Mode A — drain queue (competing consumers, ack-on-read)
    # 模式 A —— 排空队列（竞争消费者，读到即确认删除）
    # ------------------------------------------------------------------

    @abstractmethod
    async def queue_push(
        self,
        key: str,
        payload: dict,
        *,
        ttl_secs: int | None = None,
    ) -> str:
        """Append ``payload`` to the drain queue at ``key``.

        把 ``payload`` 追加到 ``key`` 对应的排空队列。

        Drain queues are ack-on-read: :meth:`queue_drain` returns each
        entry to exactly one caller and then deletes it. ``ttl_secs``
        bounds the queue's lifetime so a key whose consumer disappears
        does not accumulate entries forever.

        排空队列是"读到即确认"的：:meth:`queue_drain` 把每条消息恰好
        返回给一个调用者，随即删除。``ttl_secs`` 限定队列的生命周期，
        避免消费者消失后某个 key 无限堆积消息。

        Args:
            key (`str`):
                Queue identifier. Caller-defined naming convention; the
                bus treats it as opaque.
                队列标识。命名约定由调用方定义；总线视其为不透明字符串。
            payload (`dict`):
                JSON-serializable dict to enqueue. Schema is the
                caller's responsibility.
                要入队的 JSON 可序列化 dict。schema 由调用方负责。
            ttl_secs (`int | None`, optional):
                If set, refresh the queue key's expiry to this many
                seconds on every push (sliding TTL). ``None`` leaves an
                existing expiry unchanged; a new key has no expiry.
                若设置，则每次 push 都把队列 key 的过期时间刷新为该
                秒数（滑动 TTL）。``None`` 保持已有过期时间不变；
                新建 key 则不设过期。

        Returns:
            `str`:
                Transport-level entry id (e.g. the Redis Stream entry
                id). Useful for tracing; not required for normal
                consumption.
                传输层条目 id（如 Redis Stream entry id）。用于追踪；
                正常消费不需要它。
        """

    @abstractmethod
    async def queue_drain(
        self,
        key: str,
        max_count: int = 100,
    ) -> list[tuple[str, dict]]:
        """Drain up to ``max_count`` entries from the queue at ``key``.

        从 ``key`` 队列中排空至多 ``max_count`` 条消息。

        Reading and removing are one atomic operation, so concurrent
        callers on the same key get disjoint entries and each entry is
        delivered once. Delivery is at-most-once: an entry is gone from
        the queue as soon as it is returned, so a caller that dies
        before acting on it loses it.

        读取与删除是一个原子操作，因此并发调用同一 key 的各方拿到的
        条目互不重叠，每条恰好送达一次。投递语义是 at-most-once：
        条目一经返回就从队列消失，调用者若在处理前崩溃就会丢失它。

        Args:
            key (`str`):
                Queue identifier.
                队列标识。
            max_count (`int`, defaults to ``100``):
                Maximum number of entries to return in one call.
                Older entries are returned first; remaining entries
                stay in the queue for the next call.
                单次调用返回的最大条数。先返回较旧的条目；剩余的
                留在队列中等下次调用。

        Returns:
            `list[tuple[str, dict]]`:
                ``(entry_id, payload)`` pairs in arrival order. Empty
                list when the queue is empty.
                按到达顺序排列的 ``(entry_id, payload)`` 对。
                队列为空时返回空列表。
        """

    async def queue_read(
        self,
        key: str,
        max_count: int = 100,
    ) -> list[tuple[str, dict]]:
        """Read queue entries without removing them.

        只读取队列条目而不删除。

        Entries are returned oldest first. Callers that need a consistent
        read-modify-write cycle must hold an application-level lock shared
        with every writer of that queue.

        条目按最旧优先返回。需要一致性"读-改-写"循环的调用方，必须
        持有与该队列所有写入者共享的应用层锁。

        Args:
            key (`str`):
                Queue identifier.
                队列标识。
            max_count (`int`, defaults to ``100``):
                Maximum number of entries to return.
                返回的最大条数。

        Returns:
            `list[tuple[str, dict]]`:
                ``(entry_id, payload)`` pairs in queue order.
                按队列顺序排列的 ``(entry_id, payload)`` 对。
        """
        raise NotImplementedError("This bus does not support editable queues.")

    async def queue_replace(
        self,
        key: str,
        payloads: list[dict],
    ) -> list[str]:
        """Atomically replace a queue's contents with ``payloads``.

        用 ``payloads`` 原子地整体替换队列内容。

        The replacement preserves the supplied order and assigns fresh
        transport-level entry ids. Business-level identities therefore
        belong inside each payload rather than in the transport id.

        替换保留传入顺序，并分配全新的传输层条目 id。因此业务层面的
        身份标识应放在每条 payload 内部，而不是依赖传输 id。

        Args:
            key (`str`):
                Queue identifier.
                队列标识。
            payloads (`list[dict]`):
                Complete new queue contents in oldest-first order.
                完整的新队列内容，按最旧优先排列。

        Returns:
            `list[str]`:
                Newly assigned transport-level entry ids.
                新分配的传输层条目 id 列表。
        """
        raise NotImplementedError("This bus does not support editable queues.")

    async def queue_remove_if(
        self,
        key: str,
        matches: list[dict[str, str]],
    ) -> bool:
        """Atomically remove entries matching the supplied field values.

        原子地删除与给定字段值匹配的条目。

        Each predicate must match exactly one distinct entry. Check all
        predicates before deleting anything. Preserve other entries, their
        transport IDs, order, and the queue's expiry. An empty list is a no-op.

        每个谓词必须恰好匹配一条互不相同的条目。先校验全部谓词，
        再执行任何删除。其余条目及其传输 ID、顺序和队列过期时间均
        保持不变。空列表是空操作。

        Args:
            key (`str`):
                Queue identifier.
                队列标识。
            matches (`list[dict[str, str]]`):
                Required top-level string field values for each target.
                每个目标条目必须满足的顶层字符串字段值。

        Returns:
            `bool`:
                True when all targets matched and were removed; False when
                this execution made no change because a predicate failed.
                Transport failures can leave the outcome unknown.
                全部目标匹配并删除时返回 True；某个谓词失败导致本次
                执行未做任何修改时返回 False。传输故障可能使结果未知。
        """
        raise NotImplementedError(
            "This bus cannot conditionally remove inputs.",
        )

    @abstractmethod
    async def queue_delete(self, key: str) -> None:
        """Delete the drain queue at ``key`` and all of its entries.

        删除 ``key`` 对应的排空队列及其全部条目。

        Idempotent: a no-op when the key does not exist. Used by
        :meth:`session_purge` to drop a session's inbox during
        cascade-delete.

        幂等：key 不存在时为空操作。:meth:`session_purge` 在级联删除
        时用它清掉会话收件箱。

        Args:
            key (`str`):
                Queue identifier.
                队列标识。
        """

    # ------------------------------------------------------------------
    # Mode C — replay log (multi-consumer, externally bounded)
    # 模式 C —— 回放日志（多消费者，生命周期由外部限定）
    # ------------------------------------------------------------------

    @abstractmethod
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

        Replay logs are append-only; readers track their own cursor and
        may join at any time. Lifetime is bounded externally: by
        ``ttl_secs`` (whole key expires), by ``max_len`` (oldest
        entries trimmed once the log exceeds the cap), or by explicit
        :meth:`log_trim`.

        回放日志只追加不修改；读者自行跟踪游标，可随时加入。生命周期
        由外部限定：``ttl_secs``（整个 key 过期）、``max_len``（超出
        上限时裁掉最旧条目）、或显式调用 :meth:`log_trim`。

        Args:
            key (`str`):
                Log identifier.
                日志标识。
            payload (`dict`):
                JSON-serializable dict to append.
                要追加的 JSON 可序列化 dict。
            ttl_secs (`int | None`, optional):
                If set, refresh the key's expiry to this many seconds
                on every append (sliding TTL). ``None`` means no TTL.
                若设置，每次追加都把 key 的过期时间刷新为该秒数
                （滑动 TTL）。``None`` 表示不设 TTL。
            max_len (`int | None`, optional):
                If set, cap the log at approximately this many entries
                — older entries are trimmed when the cap is exceeded.
                The cap is approximate so the operation can use the
                backend's efficient near-trim mode (e.g. ``XADD MAXLEN
                ~N``). ``None`` means no cap.
                若设置，把日志长度限制在约该条数——超出时裁掉较旧
                条目。上限是"近似"的，以便使用后端高效的近似裁剪
                模式（如 ``XADD MAXLEN ~N``）。``None`` 表示不设上限。

        Returns:
            `str`:
                Transport-level entry id, useful as a cursor for
                subsequent :meth:`log_read` calls.
                传输层条目 id，可作为后续 :meth:`log_read` 的游标。
        """

    async def log_append_with_previous(
        self,
        key: str,
        payload: dict,
        *,
        max_len: int,
    ) -> tuple[str, str | None]:
        """Append and return (entry ID, immediate predecessor if known).

        追加并返回 (条目 ID, 紧邻前驱 ID——若可知)。

        A predecessor must be established atomically with the append.
        An empty string confirms the log was empty. None means unknown.

        前驱必须与追加操作原子地确定。空字符串确认追加前日志为空；
        None 表示无法确定。
        """
        return await self.log_append(key, payload, max_len=max_len), None

    @staticmethod
    def log_cursor_precedes(left: str, right: str) -> bool | None:
        """Order cursors when both log records may already be trimmed.

        在两条日志记录可能都已被裁剪的情况下比较游标先后。

        Return None for distinct cursors when only log_read exposes order.

        若只有 log_read 才能揭示顺序，则对不相同的游标返回 None。
        """
        return False if left == right else None

    @abstractmethod
    async def log_read(
        self,
        key: str,
        since: str | None = None,
        max_count: int = 100,
    ) -> list[tuple[str, dict]]:
        """Read up to ``max_count`` entries from the replay log at
        ``key``, starting after ``since``.

        从 ``key`` 回放日志中读取 ``since`` 之后的至多 ``max_count``
        条记录。

        Reads are non-destructive: the same entries can be returned to
        any number of readers, or to the same reader on retry. Each
        reader is responsible for tracking its own cursor.

        读取是非破坏性的：同一批条目可以返回给任意多个读者，也可以
        在同一读者重试时再次返回。每个读者负责跟踪自己的游标。

        Args:
            key (`str`):
                Log identifier.
                日志标识。
            since (`str | None`, optional):
                Cursor — return entries strictly newer than this id.
                Pass the last ``entry_id`` from the previous read.
                ``None`` reads from the beginning of the log.
                游标——只返回严格新于该 id 的条目。传入上次读取的
                最后一个 ``entry_id``。``None`` 从日志开头读起。
            max_count (`int`, defaults to ``100``):
                Maximum number of entries to return.
                返回的最大条数。

        Returns:
            `list[tuple[str, dict]]`:
                ``(entry_id, payload)`` pairs in append order. Empty
                list when no entries are newer than ``since``.
                按追加顺序排列的 ``(entry_id, payload)`` 对。没有
                比 ``since`` 更新的条目时返回空列表。
        """

    @abstractmethod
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
                ``None`` drops the entire log (i.e. deletes the key).
                删除 id 严格旧于该值的全部条目。``None`` 删除整个
                日志（即删除该 key）。
        """

    # ------------------------------------------------------------------
    # Mode D — transient broadcast (fire-and-forget)
    # 模式 D —— 瞬时广播（即发即弃）
    # ------------------------------------------------------------------

    @abstractmethod
    async def publish(
        self,
        key: str,
        payload: dict,
    ) -> None:
        """Publish ``payload`` on the broadcast channel ``key``.

        在广播频道 ``key`` 上发布 ``payload``。

        Only subscribers connected at the moment of publish receive the
        payload — no history is retained. Use for wake-up signals or
        short-lived notifications where missed-while-offline is
        acceptable.

        只有发布瞬间已连接的订阅者能收到载荷——不保留历史。适用于
        唤醒信号或短暂通知这类"离线错过也可接受"的场景。

        Args:
            key (`str`):
                Channel identifier.
                频道标识。
            payload (`dict`):
                JSON-serializable dict delivered as-is to subscribers.
                JSON 可序列化 dict，原样投递给订阅者。
        """

    @abstractmethod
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

        Subscriptions are best-effort: only payloads published *after*
        the subscription is established are delivered. Callers own the
        generator's lifetime — closing it releases the underlying
        subscription.

        订阅是尽力而为的：只投递订阅建立*之后*发布的载荷。生成器的
        生命周期由调用方掌握——关闭它即释放底层订阅。

        Args:
            key (`str`):
                Channel identifier.
                频道标识。
            on_ready (`Callable[[], None] | None`, optional):
                If supplied, invoked exactly once after the underlying
                subscription is established and before any payload is
                yielded. Used by callers that need to block a
                bootstrapping step (e.g.
                ``SessionTriggerListenerManager.start``) until the
                subscription is live, so a publish-immediately-after
                race is impossible.
                若提供，则在底层订阅建立后、任何载荷 yield 之前恰好
                调用一次。供需要阻塞某个启动步骤（如
                ``SessionTriggerListenerManager.start``）直到订阅生效
                的调用方使用，从而杜绝"刚启动就 publish"的竞态。
            on_barrier (optional):
                Register a flush coroutine once the subscription is ready.
                It must wait until this iterator has yielded all preceding
                notifications. The caller may cancel a pending flush when
                closing the subscription.
                订阅就绪后注册一个 flush 协程。该协程必须等到本迭代器
                把此前收到的通知全部 yield 完毕才返回。调用方关闭订阅
                时可以取消尚未完成的 flush。

        Yields:
            `dict`:
                Each payload originally passed to :meth:`publish`.
                每条最初传给 :meth:`publish` 的载荷。
        """
        # The empty `yield` makes Python treat this as an async generator
        # function (return type AsyncGenerator) rather than a coroutine
        # returning an AsyncGenerator. Subclasses override it; this body
        # never runs.
        # 这个空的 `yield` 让 Python 把本方法视为异步生成器函数
        # （返回类型 AsyncGenerator），而不是"返回 AsyncGenerator 的
        # 协程"。子类会覆盖它；此函数体永远不会执行。
        if False:  # pylint: disable=using-constant-test
            yield  # pylint: disable=unreachable

    # ------------------------------------------------------------------
    # Mode E — distributed lock (cluster-wide mutex)
    # 模式 E —— 分布式锁（集群级互斥）
    # ------------------------------------------------------------------

    @abstractmethod
    @asynccontextmanager
    async def acquire_lock(
        self,
        key: str,
        *,
        ttl_secs: int = 600,
    ) -> AsyncGenerator[None, None]:
        """Acquire a distributed mutex on ``key``.

        获取 ``key`` 上的分布式互斥锁。

        Blocks until the lock is acquired, then yields. The
        implementation maintains the lock across long-running
        bodies (typically with a heartbeat task that renews the
        TTL) so the lease only expires if the holding process
        actually crashes — at which point another acquirer may
        take over after at most ``ttl_secs``.

        阻塞直到拿到锁，然后 yield。实现会在长时间运行的锁体期间
        维持锁（通常用一个心跳任务续租 TTL），因此只有持有进程真正
        崩溃时租约才会过期——那时其他竞争者至多等 ``ttl_secs`` 即可
        接管。

        Args:
            key (`str`):
                Lock identifier.
                锁标识。
            ttl_secs (`int`, defaults to ``600``):
                Lease duration in seconds. The implementation
                should renew this periodically while the body
                runs; callers do not need to.
                租期秒数。实现应在锁体运行期间周期性续租；
                调用方无需操心。

        Yields:
            `None`: while the lock is held.
                持锁期间。
        """
        # The decorator-based abstract method requires a body for
        # @asynccontextmanager to work; subclasses override it.
        # 基于装饰器的抽象方法需要一个函数体才能让 @asynccontextmanager
        # 正常工作；子类会覆盖它。
        if False:  # pylint: disable=using-constant-test
            yield  # pylint: disable=unreachable

    @asynccontextmanager
    async def acquire_lock_bounded(
        self,
        key: str,
        *,
        ttl_secs: int = 600,
        timeout_secs: float = 2.0,
    ) -> AsyncGenerator[None, None]:
        """Bound contention waiting without timing out the lock body.

        限定"抢锁等待"的时长，但不对锁体本身设超时。

        Custom buses must make cancellation during ``acquire_lock`` safe:
        resolve ambiguous acquisitions and release only their own lease.
        Redis attempts cleanup within its own finite deadline, so cleanup
        may outlast the contention deadline. If transport cleanup times out,
        the lock TTL is the final fallback.

        自定义总线必须保证 ``acquire_lock`` 期间被取消是安全的：
        解决结果不明的抢锁请求，且只释放自己的租约。Redis 实现在
        自己的有限截止时间内尝试清理，因此清理可能晚于抢锁等待的
        截止时间结束。若传输层清理超时，锁 TTL 是最终兜底。

        Args:
            key (`str`): Lock identifier. 锁标识。
            ttl_secs (`int`): Renewable lease duration. 可续租的租期。
            timeout_secs (`float`): Maximum contention wait.
                抢锁等待的最长时间。

        Yields:
            `None`: While holding the lock. 持锁期间。

        Raises:
            `TimeoutError`: The contention deadline expired.
                抢锁等待超时。
        """
        async with AsyncExitStack() as stack:
            async with asyncio.timeout(timeout_secs):
                await stack.enter_async_context(
                    self.acquire_lock(key, ttl_secs=ttl_secs),
                )
            yield

    @abstractmethod
    async def is_locked(self, key: str) -> bool:
        """Return whether ``key`` currently holds a lock.

        返回 ``key`` 当前是否被加锁。

        Args:
            key (`str`):
                Lock identifier (same key passed to
                :meth:`acquire_lock`).
                锁标识（与传给 :meth:`acquire_lock` 的 key 相同）。

        Returns:
            `bool`:
                ``True`` if some process holds the lock right now.
                此刻有进程持有该锁则为 ``True``。
        """

    @abstractmethod
    async def try_lock(self, key: str, *, ttl_secs: int = 600) -> bool:
        """Claim ``key`` without blocking (non-blocking mutex).

        非阻塞地认领 ``key``（非阻塞互斥）。

        Unlike :meth:`acquire_lock` (which waits until free), this
        returns immediately: ``True`` if acquired, ``False`` if already
        held. Release with :meth:`unlock`. Used to make an at-least-once
        queue drain effectively once — the node that wins the claim for
        a key does the work; the others skip.

        与 :meth:`acquire_lock`（等到空闲为止）不同，本方法立即返回：
        拿到为 ``True``，已被持有为 ``False``。用 :meth:`unlock` 释放。
        用于把 at-least-once 的队列排空变成"实际只执行一次"——赢得
        某 key 认领的节点干活，其余节点跳过。

        Args:
            key (`str`):
                Lock identifier.
                锁标识。
            ttl_secs (`int`, defaults to ``600``):
                Lease duration; the claim expires automatically so a
                crashed holder cannot block the key forever.
                租期；认领自动过期，崩溃的持有者不会永久占住 key。

        Returns:
            `bool`:
                ``True`` if the lock was acquired.
                成功拿到锁则为 ``True``。
        """

    @abstractmethod
    async def unlock(self, key: str) -> None:
        """Release a lock claimed via :meth:`try_lock` (best-effort).

        释放通过 :meth:`try_lock` 认领的锁（尽力而为）。"""

    # ------------------------------------------------------------------
    # Mode F — registry map (hash-keyed namespace)
    # 模式 F —— 注册表映射（Hash 结构的命名空间）
    # ------------------------------------------------------------------

    @abstractmethod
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

        If the namespace does not exist it is created. When
        ``ttl_secs`` is supplied, the namespace's TTL is refreshed
        (sliding) — individual fields do not carry independent TTLs.

        命名空间不存在则创建。提供 ``ttl_secs`` 时刷新整个命名空间的
        TTL（滑动式）——单个字段没有独立的 TTL。

        Args:
            namespace (`str`):
                Registry key (e.g. ``"agentscope:bg_tasks:sess123"``).
                注册表 key（如 ``"agentscope:bg_tasks:sess123"``）。
            field (`str`):
                Field name within the registry.
                注册表内的字段名。
            value (`str`):
                Serialized value to store.
                要存储的序列化值。
            ttl_secs (`int | None`, optional):
                Refresh the namespace expiry to this many seconds.
                把命名空间过期时间刷新为该秒数。
        """

    @abstractmethod
    async def registry_set_if(
        self,
        namespace: str,
        field: str,
        value: str,
        *,
        expected: str | None,
        ttl_secs: int | None = None,
    ) -> bool:
        """Set ``field`` only while it still holds ``expected``.

        仅当 ``field`` 仍等于 ``expected`` 时才写入。

        Compare-and-set, so a caller that read a value, decided on a new
        one, and comes back to write it can tell whether anyone else
        moved it meanwhile — without holding a lock across the think
        time. The bus never interprets the value.

        比较并交换（CAS）：调用方先读值、思考决定新值、再回来写入时，
        能判断期间是否有别人改过——而无需在整个思考期间持锁。
        总线从不解释值的含义。

        Args:
            namespace (`str`):
                Registry key.
                注册表 key。
            field (`str`):
                Field name within the registry.
                注册表内的字段名。
            value (`str`):
                Serialized value to store.
                要存储的序列化值。
            expected (`str | None`):
                The value the caller last read. The write is skipped
                when the stored value differs. ``None`` creates the field
                only if it does not exist.
                调用方上次读到的值。存储值与之不同则跳过写入。
                ``None`` 表示仅当字段不存在时才创建。
            ttl_secs (`int | None`, optional):
                Refresh the namespace expiry when the write happens.
                写入发生时刷新命名空间过期时间。

        Returns:
            `bool`:
                ``True`` when the value was written.
                值被成功写入时为 ``True``。
        """

    async def registry_del_if(  # pylint: disable=unused-argument
        self,
        namespace: str,
        field: str,
        *,
        expected: str,
    ) -> bool:
        """Delete a field atomically only if its value still matches.

        仅当字段值仍与预期一致时才原子地删除该字段。

        Backends may override this optional operation. The default leaves
        data intact so existing adapters remain usable without an unsafe
        read-then-delete fallback.

        后端可以覆盖这个可选操作。默认实现保持数据不动，使既有适配器
        无需退化为不安全的"先读后删"也能继续工作。

        Args:
            namespace (`str`): The registry key. 注册表 key。
            field (`str`): The field to remove. 要删除的字段。
            expected (`str`): The previously observed value.
                此前观察到的值。

        Returns:
            `bool`: True if deleted; False if absent, changed, or unsupported.
                删除成功为 True；字段不存在、值已变化或不支持时为 False。
        """
        return False

    @abstractmethod
    async def registry_pop(self, namespace: str, field: str) -> str | None:
        """Read ``field`` and remove it in one step.

        一步完成"读取 ``field`` 并删除"。

        Lets a value be consumed exactly once however many callers race
        for it: only one sees it, the rest get ``None``.

        无论多少调用方竞争，一个值都恰好被消费一次：只有一方拿到值，
        其余都得到 ``None``。

        Args:
            namespace (`str`):
                Registry key.
                注册表 key。
            field (`str`):
                Field to take.
                要取走的字段。

        Returns:
            `str | None`:
                The stored value, or ``None`` when absent.
                存储的值；字段不存在时为 ``None``。
        """

    @abstractmethod
    async def registry_del(self, namespace: str, field: str) -> None:
        """Remove ``field`` from the registry at ``namespace``.

        从 ``namespace`` 注册表中删除 ``field``。

        A no-op when the field or namespace does not exist.

        字段或命名空间不存在时为空操作。

        Args:
            namespace (`str`):
                Registry key.
                注册表 key。
            field (`str`):
                Field to remove.
                要删除的字段。
        """

    @abstractmethod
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

    async def registry_has_entries(self, namespace: str) -> bool:
        """Return whether the registry contains at least one field.

        返回注册表是否至少包含一个字段。"""
        return bool(await self.registry_getall(namespace))

    @abstractmethod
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
                All entries. Empty dict when the namespace is absent.
                全部条目。命名空间不存在时为空 dict。
        """

    @abstractmethod
    async def registry_get(
        self,
        namespace: str,
        field: str,
    ) -> str | None:
        """Return the value of a single ``field`` in the registry at
        ``namespace``, or ``None`` if absent.

        返回 ``namespace`` 注册表中单个 ``field`` 的值；不存在则
        返回 ``None``。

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

    async def registry_get_many(
        self,
        namespace: str,
        fields: list[str],
    ) -> list[str | None]:
        """Read selected fields in order, using None for missing values.

        按给定顺序读取指定字段，缺失的值用 None 占位。

        Custom buses may override this compatible fallback with a batch read.

        自定义总线可以用批量读取覆盖这个兼容性兜底实现。
        """
        return [await self.registry_get(namespace, field) for field in fields]

    @abstractmethod
    async def registry_drop(self, namespace: str) -> None:
        """Delete the entire registry at ``namespace``.

        删除 ``namespace`` 对应的整个注册表。

        Idempotent: a no-op when the namespace does not exist.

        幂等：命名空间不存在时为空操作。

        Args:
            namespace (`str`):
                Registry key to delete.
                要删除的注册表 key。
        """

    # ==================================================================
    # Deprecated domain helpers
    # 已废弃的领域辅助方法
    #
    # These thin shells delegate to the generic primitives above. They
    # exist so that code written against the old API keeps working for
    # one release cycle; new code should use the primitives + MessageBusKeys
    # (or the standalone functions in agentscope.app._service) directly.
    #
    # 这些薄壳方法只是委托给上面的通用原语。保留它们是为了让基于旧
    # API 的代码在一个发布周期内继续可用；新代码应直接使用
    # 原语 + MessageBusKeys（或 agentscope.app._service 中的独立函数）。
    #
    # The _XXX_KEY class-level constants are kept as well — some tests
    # reference them — but new code should use MessageBusKeys instead.
    #
    # _XXX_KEY 类级常量也一并保留——有些测试引用它们——但新代码
    # 应改用 MessageBusKeys。
    # ==================================================================

    # Key constants (kept for backward compat) -------------------------
    # key 常量（为向后兼容而保留）--------------------------------------

    _SESSION_LOCK_KEY = "agentscope:session:lock:{sid}"
    _SESSION_EVENTS_KEY = "agentscope:session:events:{sid}"
    _SESSION_CANCEL_KEY = "agentscope:session:cancel"
    _SESSION_RUN_TTL_SECS = 600
    _SESSION_REPLAY_MAX_LEN = 1000
    _INBOX_KEY = "agentscope:inbox:{sid}"
    _WAKEUP_QUEUE_KEY = "agentscope:wakeups"
    _WAKEUP_SIGNAL_KEY = "agentscope:wakeup_signal"
    _BG_TASKS_KEY = "agentscope:bg_tasks:{sid}"
    _BG_TASKS_TTL_SECS = 86400
    _TASK_CANCEL_KEY = "agentscope:task:cancel"

    # Session run coordination -----------------------------------------
    # 会话运行协调 ------------------------------------------------------

    @deprecated(
        "Use acquire_lock(MessageBusKeys.session_lock(sid), ...) directly.",
    )
    @asynccontextmanager
    async def session_run(self, session_id: str) -> AsyncGenerator[None, None]:
        """Acquire the session lock, yield, then trim the replay log.

        获取会话锁，yield 执行锁体，结束后清空回放日志。"""
        async with self.acquire_lock(
            self._SESSION_LOCK_KEY.format(sid=session_id),
            ttl_secs=self._SESSION_RUN_TTL_SECS,
        ):
            try:
                yield
            finally:
                await self.log_trim(
                    self._SESSION_EVENTS_KEY.format(sid=session_id),
                )

    @deprecated(
        "Use is_locked(MessageBusKeys.session_lock(sid)) directly.",
    )
    async def session_is_running(self, session_id: str) -> bool:
        """Check whether some process holds the session lock.

        检查是否有进程正持有该会话的锁（即会话是否在运行）。"""
        return await self.is_locked(
            self._SESSION_LOCK_KEY.format(sid=session_id),
        )

    @deprecated(
        "Use publish_session_event(bus, sid, event) from "
        "agentscope.app._bus_ops directly.",
    )
    async def session_publish_event(
        self,
        session_id: str,
        event: dict,
    ) -> str:
        """Append + fan-out a session event.

        追加 + 扇出一条会话事件：先写回放日志（供断线重连回放），
        再向实时频道 publish（附带 ``_entry_id`` 供订阅者衔接游标）。"""
        key = self._SESSION_EVENTS_KEY.format(sid=session_id)
        entry_id = await self.log_append(
            key,
            event,
            max_len=self._SESSION_REPLAY_MAX_LEN,
        )
        await self.publish(key, {**event, "_entry_id": entry_id})
        return entry_id

    @deprecated(
        "Use log_read(MessageBusKeys.session_events(sid), ...) directly.",
    )
    async def session_read_events(
        self,
        session_id: str,
        since: str | None = None,
        max_count: int = 1000,
    ) -> list[tuple[str, dict]]:
        """Read events from the session's replay log.

        从会话的回放日志中读取事件。"""
        return await self.log_read(
            self._SESSION_EVENTS_KEY.format(sid=session_id),
            since=since,
            max_count=max_count,
        )

    @deprecated(
        "Use subscribe(MessageBusKeys.session_events(sid), ...) directly, "
        "skipping SESSION_BARRIER_FIELD markers and stripping _entry_id.",
    )
    async def session_subscribe_events(
        self,
        session_id: str,
        *,
        on_ready: Callable[[], None] | None = None,
    ) -> AsyncGenerator[dict, None]:
        """Live-subscribe to session events, stripping _entry_id.

        实时订阅会话事件，跳过屏障标记帧并剥离 _entry_id。"""
        key = self._SESSION_EVENTS_KEY.format(sid=session_id)
        async for payload in self.subscribe(key, on_ready=on_ready):
            if MessageBusKeys.SESSION_BARRIER_FIELD not in payload:
                yield session_event_payload(payload)

    # Cross-process cancel ---------------------------------------------
    # 跨进程取消 --------------------------------------------------------

    @deprecated(
        "Use publish(MessageBusKeys.session_cancel_channel(), "
        "{'session_id': sid}) directly.",
    )
    async def session_publish_cancel(self, session_id: str) -> None:
        """Broadcast a session cancel request.

        广播一条会话取消请求。"""
        await self.publish(
            self._SESSION_CANCEL_KEY,
            {"session_id": session_id},
        )

    @deprecated(
        "Use subscribe(MessageBusKeys.session_cancel_channel(), ...) "
        "directly, extracting session_id from the payload.",
    )
    async def session_subscribe_cancel(
        self,
        *,
        on_ready: Callable[[], None] | None = None,
    ) -> AsyncGenerator[str, None]:
        """Subscribe to session cancel broadcasts, yielding session ids.

        订阅会话取消广播，逐条 yield 会话 id。"""
        async for payload in self.subscribe(
            self._SESSION_CANCEL_KEY,
            on_ready=on_ready,
        ):
            sid = payload.get("session_id")
            if isinstance(sid, str):
                yield sid

    # Purge -------------------------------------------------------------
    # 清除 --------------------------------------------------------------

    @deprecated(
        "Call log_trim / queue_delete / registry_drop with "
        "MessageBusKeys directly.",
    )
    async def session_purge(self, session_id: str) -> None:
        """Delete all per-session bus state.

        删除某会话在总线上的全部状态（事件日志、收件箱、输入队列、
        各类注册表条目、后台任务注册表等）。"""
        await self.log_trim(self._SESSION_EVENTS_KEY.format(sid=session_id))
        await self.queue_delete(self._INBOX_KEY.format(sid=session_id))
        await self.queue_delete(MessageBusKeys.chat_inputs(session_id))
        routing = await self.registry_get(
            MessageBusKeys.chat_input_pending_registry(),
            session_id,
        )
        if routing is not None:
            user_id = json.loads(routing)["user_id"]
            await self.registry_del(
                MessageBusKeys.chat_input_user_sessions(user_id),
                session_id,
            )
            await self.registry_del(
                MessageBusKeys.chat_idle_receipt_counts(user_id),
                session_id,
            )
        await self.registry_drop(
            MessageBusKeys.chat_input_payloads(session_id),
        )
        await self.registry_drop(MessageBusKeys.chat_input_claim(session_id))
        await self.registry_drop(MessageBusKeys.chat_submissions(session_id))
        await self.registry_drop(
            MessageBusKeys.chat_input_cancellations(session_id),
        )
        await self.registry_del(
            MessageBusKeys.chat_input_pending_registry(),
            session_id,
        )
        await self.registry_del(
            MessageBusKeys.chat_input_inflight_registry(),
            session_id,
        )
        await self.registry_del(
            MessageBusKeys.chat_active_reply_registry(),
            session_id,
        )
        await self.registry_drop(self._BG_TASKS_KEY.format(sid=session_id))

    # Inbox -----------------------------------------------------------
    # 收件箱 ------------------------------------------------------------

    @deprecated(
        "Use queue_push(MessageBusKeys.inbox(sid), ...) directly.",
    )
    async def inbox_push(
        self,
        session_id: str,
        msg: dict,
        *,
        ttl_secs: int | None = None,
    ) -> str:
        """Push a message to a session's inbox.

        向会话收件箱 push 一条消息。"""
        return await self.queue_push(
            self._INBOX_KEY.format(sid=session_id),
            msg,
            ttl_secs=ttl_secs,
        )

    @deprecated(
        "Use queue_drain(MessageBusKeys.inbox(sid), ...) directly.",
    )
    async def inbox_drain(
        self,
        session_id: str,
        max_count: int = 100,
    ) -> list[tuple[str, dict]]:
        """Drain pending inbox messages for a session.

        排空某会话收件箱中待处理的消息。"""
        return await self.queue_drain(
            self._INBOX_KEY.format(sid=session_id),
            max_count=max_count,
        )

    # Wakeup ----------------------------------------------------------
    # 唤醒 --------------------------------------------------------------

    @deprecated(
        "Use enqueue_run_trigger(bus, ...) from "
        "agentscope.app._bus_ops directly.",
    )
    async def enqueue_wakeup(
        self,
        user_id: str,
        session_id: str,
        agent_id: str,
    ) -> None:
        """Enqueue an idle-session wake-up.

        入队一次"空闲会话唤醒"：先写持久触发队列，再 publish 瞬时
        信号轻推调度器。"""
        await self.queue_push(
            self._WAKEUP_QUEUE_KEY,
            {
                "user_id": user_id,
                "session_id": session_id,
                "agent_id": agent_id,
                "kind": MessageBusKeys.WAKEUP_KIND_WAKE,
                "input": None,
            },
        )
        await self.publish(self._WAKEUP_SIGNAL_KEY, {})

    @deprecated(
        "Use enqueue_run_trigger(bus, ...) from "
        "agentscope.app._bus_ops directly.",
    )
    async def enqueue_input(
        self,
        user_id: str,
        session_id: str,
        agent_id: str,
        *,
        kind: str,
        inputs: dict | None = None,
    ) -> None:
        """Enqueue a typed run trigger.

        入队一条带类型的运行触发（kind 决定调度器如何启动运行）。"""
        await self.queue_push(
            self._WAKEUP_QUEUE_KEY,
            {
                "user_id": user_id,
                "session_id": session_id,
                "agent_id": agent_id,
                "kind": kind,
                "input": inputs,
            },
        )
        await self.publish(self._WAKEUP_SIGNAL_KEY, {})

    @deprecated(
        "Use queue_drain(MessageBusKeys.wakeup_queue(), ...) directly.",
    )
    async def dequeue_wakeups(
        self,
        max_count: int = 64,
    ) -> list[dict]:
        """Drain pending run-trigger entries.

        排空待处理的运行触发条目（只返回 payload，丢弃传输 id）。"""
        entries = await self.queue_drain(
            self._WAKEUP_QUEUE_KEY,
            max_count=max_count,
        )
        return [payload for _entry_id, payload in entries]

    @deprecated(
        "Use subscribe(MessageBusKeys.wakeup_signal(), ...) directly.",
    )
    async def subscribe_wakeup_signal(
        self,
        *,
        on_ready: Callable[[], None] | None = None,
    ) -> AsyncGenerator[dict, None]:
        """Subscribe to the shared wake-up signal channel.

        订阅共享的唤醒信号频道。"""
        async for payload in self.subscribe(
            self._WAKEUP_SIGNAL_KEY,
            on_ready=on_ready,
        ):
            yield payload

    # Background task registry -------------------------------------------
    # 后台任务注册表 ------------------------------------------------------

    @deprecated(
        "Use registry_set(MessageBusKeys.bg_tasks(sid), ...) directly.",
    )
    async def bg_task_register(
        self,
        session_id: str,
        task_id: str,
        metadata: str,
    ) -> None:
        """Register a background task.

        注册一个后台任务。"""
        await self.registry_set(
            self._BG_TASKS_KEY.format(sid=session_id),
            task_id,
            metadata,
            ttl_secs=self._BG_TASKS_TTL_SECS,
        )

    @deprecated(
        "Use registry_del(MessageBusKeys.bg_tasks(sid), tid) directly.",
    )
    async def bg_task_unregister(
        self,
        session_id: str,
        task_id: str,
    ) -> None:
        """Unregister a background task.

        注销一个后台任务。"""
        await self.registry_del(
            self._BG_TASKS_KEY.format(sid=session_id),
            task_id,
        )

    @deprecated(
        "Use registry_exists(MessageBusKeys.bg_tasks(sid), tid) directly.",
    )
    async def bg_task_exists(
        self,
        session_id: str,
        task_id: str,
    ) -> bool:
        """Check whether a background task is registered.

        检查某后台任务是否已注册。"""
        return await self.registry_exists(
            self._BG_TASKS_KEY.format(sid=session_id),
            task_id,
        )

    @deprecated(
        "Use registry_getall(MessageBusKeys.bg_tasks(sid)) directly.",
    )
    async def bg_task_list(
        self,
        session_id: str,
    ) -> dict[str, str]:
        """List all background tasks for a session.

        列出某会话的全部后台任务。"""
        return await self.registry_getall(
            self._BG_TASKS_KEY.format(sid=session_id),
        )

    @deprecated(
        "Use registry_drop(MessageBusKeys.bg_tasks(sid)) directly.",
    )
    async def bg_task_purge(self, session_id: str) -> None:
        """Delete all background task entries for a session.

        删除某会话的全部后台任务条目。"""
        await self.registry_drop(
            self._BG_TASKS_KEY.format(sid=session_id),
        )

    @deprecated(
        "Use publish(MessageBusKeys.task_cancel_channel(), "
        "{'task_id': tid}) directly.",
    )
    async def task_publish_cancel(self, task_id: str) -> None:
        """Broadcast a cancel request for a single background task.

        广播针对单个后台任务的取消请求。"""
        await self.publish(self._TASK_CANCEL_KEY, {"task_id": task_id})

    @deprecated(
        "Use subscribe(MessageBusKeys.task_cancel_channel(), ...) "
        "directly, extracting task_id from the payload.",
    )
    async def task_subscribe_cancel(
        self,
        *,
        on_ready: Callable[[], None] | None = None,
    ) -> AsyncGenerator[str, None]:
        """Subscribe to task cancel broadcasts, yielding task ids.

        订阅任务取消广播，逐条 yield 任务 id。"""
        async for payload in self.subscribe(
            self._TASK_CANCEL_KEY,
            on_ready=on_ready,
        ):
            tid = payload.get("task_id")
            if isinstance(tid, str):
                yield tid
