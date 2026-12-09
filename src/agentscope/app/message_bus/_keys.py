# -*- coding: utf-8 -*-
"""Centralised registry of message-bus key/namespace conventions used
by application-layer services.

消息总线 key/命名空间约定的集中登记处，供应用层服务使用。

:class:`~agentscope.app.message_bus.MessageBus` itself stays
domain-agnostic — it exposes only generic primitives
(``publish`` / ``subscribe`` / ``queue_*`` / ``log_*`` / ``registry_*``
/ ``acquire_lock``). All business-specific key formats live here so
they can be audited, migrated, and (eventually) ported off from the
current scattered ``_BASE_…_KEY`` constants on ``MessageBus``.

MessageBus 本身保持"业务无关"——只暴露通用原语（publish / subscribe /
queue_* / log_* / registry_* / acquire_lock）。所有业务相关的 key 格式
都集中放在这里，便于审计、迁移，并（最终）取代目前散落在 MessageBus
上的 ``_BASE_…_KEY`` 常量。

Add new business keys here as needed. As legacy keys are migrated off
``MessageBus``, they should move into this class as well.

新业务 key 按需加在这里；旧 key 从 MessageBus 迁出时也应移入本类。
"""

from typing import Final


class MessageBusKeys:  # pylint: disable=too-many-public-methods
    """Application-layer key conventions for the message bus.

    消息总线的应用层 key 命名约定。

    A flat registry of key/namespace builders — it grows one method per
    business key, so the public-method count is expected to be high.

    这是一个扁平的 key/命名空间构造器登记表——每个业务 key 对应一个
    方法，因此公开方法数量多是预期内的。
    """

    # ------------------------------------------------------------------
    # Run-trigger queue — the discriminator carried by each entry on the
    # shared trigger queue, telling the dispatcher how to spawn the run.
    # Centralised here (rather than on ``MessageBus``) so the bus stays
    # free of business vocabulary.
    #
    # 运行触发队列 —— 共享触发队列上每条消息携带的类型标识
    # （discriminator），告诉调度器如何启动这次运行。集中放在这里
    # （而不是 MessageBus 上），让总线保持不含业务词汇。
    # ------------------------------------------------------------------

    WAKEUP_KIND_WAKE: Final = "wake"
    """Trigger kind: wake an *idle* session to drain pending inbox
    content. The dispatcher spawns the run with ``input_msg=None`` and
    skips the session entirely while it is already running.

    触发类型：唤醒*空闲*会话去排空收件箱中待处理的内容。调度器以
    ``input_msg=None`` 启动运行；若会话已在运行则直接跳过该会话。"""

    WAKEUP_KIND_RESUME: Final = "resume"
    """Trigger kind: resume a session parked on an awaiting tool call by
    feeding it a human-in-the-loop result. The dispatcher spawns the run
    with the carried ``input`` event and — unlike ``wake`` — must *not*
    drop the entry while the session is running; it re-queues until the
    parked run releases its lock.

    触发类型：向停在"等待工具调用"状态的会话喂入人工介入（HITL）
    结果，使其恢复运行。调度器用携带的 ``input`` 事件启动运行；与
    ``wake`` 不同——会话正在运行时*不能*丢弃该条目，而是重新入队，
    直到挂起的运行释放锁为止。"""

    WAKEUP_KIND_MESSAGE: Final = "message"
    """Trigger kind: start a new turn from a genuine user ``Msg`` (e.g. an
    inbound channel message). The dispatcher spawns the run with the
    carried message as ``input_msg`` so it is persisted and reasoned over
    as a real user turn. Like ``resume`` (and unlike ``wake``) it carries
    input, so it is re-queued rather than dropped while the session is
    running.

    触发类型：以一条真实的用户 ``Msg``（如渠道入站消息）开启新一轮
    对话。调度器把携带的消息作为 ``input_msg`` 启动运行，使其作为
    真实用户轮次被持久化和推理。与 ``resume`` 一样（不同于 ``wake``）
    它携带输入，因此会话运行中会被重新入队而非丢弃。"""

    WAKEUP_KIND_QUEUED_MESSAGE: Final = "queued_message"
    """Trigger kind: drain the next ordinary browser input from the
    session's FIFO turn queue. Busy or HITL-parked sessions defer this
    trigger until the current reply has fully finished.

    触发类型：从会话的 FIFO 轮次队列中取出下一条普通浏览器输入。
    忙碌或停在 HITL 等待中的会话会推迟该触发，直到当前回复完全结束。"""

    # ------------------------------------------------------------------
    # Cross-session UI projection — a generic per-session Redis-hash
    # store onto which one session can project UI cards owned by another
    # (e.g. a team member's pending HITL request projected onto its
    # leader). The ``kind`` prefix on each field lets a single target
    # session carry several independent projection feeds without key
    # collisions, so new projection features reuse this store rather
    # than minting their own.
    #
    # 跨会话 UI 投影 —— 一个通用的按会话划分的 Redis Hash 存储，
    # 一个会话可以把属于另一个会话的 UI 卡片投影过来（例如团队成员
    # 待处理的 HITL 请求投影到其 leader 会话上）。每个字段带 ``kind``
    # 前缀，使同一个目标会话可以承载多条互不冲突的投影流，新的投影
    # 功能应复用此存储而不是另造 key。
    # ------------------------------------------------------------------

    _PROJECTION_NS = "agentscope:session:projection:{sid}"
    """Redis-hash namespace key template (per *target* session id).

    Redis Hash 命名空间 key 模板（按*目标*会话 id 划分）。"""

    @classmethod
    def projection_namespace(cls, target_session_id: str) -> str:
        """Return the registry namespace for a session's projections.

        返回某会话投影条目所在的注册表命名空间。

        Args:
            target_session_id (`str`):
                The session the entries are projected onto (the session
                whose UI renders them).
                条目被投影到的目标会话（即负责渲染这些条目的 UI 所属会话）。

        Returns:
            `str`:
                The Redis-hash namespace key.
                Redis Hash 命名空间 key。
        """
        return cls._PROJECTION_NS.format(sid=target_session_id)

    @staticmethod
    def projection_field(kind: str, entry_id: str) -> str:
        """Return the hash field key for a single projected entry.

        返回单条投影条目的 Hash 字段 key。

        The ``kind`` prefix namespaces the field so different projection
        feeds sharing one target session never collide, and so a feed
        can be listed/purged by scanning for its prefix.

        ``kind`` 前缀为字段划分命名空间：共享同一目标会话的不同投影流
        永远不会冲突，且可以按前缀扫描来列举/清除某条投影流。

        Args:
            kind (`str`):
                The projection feed this entry belongs to (e.g.
                ``"subagent_hitl"``).
                该条目所属的投影流（如 ``"subagent_hitl"``）。
            entry_id (`str`):
                The entry's identity within the feed, unique per
                ``kind`` (e.g. ``"{worker_session_id}:{reply_id}"``).
                条目在该流内的标识，在同一 ``kind`` 下唯一
                （如 ``"{worker_session_id}:{reply_id}"``）。

        Returns:
            `str`:
                The hash field key, ``"{kind}:{entry_id}"``.
                Hash 字段 key，格式为 ``"{kind}:{entry_id}"``。
        """
        return f"{kind}:{entry_id}"

    @staticmethod
    def projection_field_prefix(kind: str) -> str:
        """Return the field-key prefix that identifies one feed.

        返回标识某条投影流的字段 key 前缀。

        Used to filter :meth:`MessageBus.registry_getall` down to a
        single ``kind`` when listing or purging.

        列举或清除时，用它把 :meth:`MessageBus.registry_getall` 的结果
        过滤到单个 ``kind``。

        Args:
            kind (`str`):
                The projection feed.
                投影流名称。

        Returns:
            `str`:
                The field-key prefix, ``"{kind}:"``.
                字段 key 前缀，格式为 ``"{kind}:"``。
        """
        return f"{kind}:"

    # ------------------------------------------------------------------
    # Session event stream (replay log + live pub/sub)
    # 会话事件流（回放日志 + 实时 pub/sub 双通道）
    # ------------------------------------------------------------------

    _SESSION_EVENTS = "agentscope:session:events:{sid}"

    SESSION_BARRIER_FIELD: Final = "_session_subscription_barrier"
    """Reserved field for live subscription markers on the session channel.

    会话频道上实时订阅"屏障标记"帧的保留字段；原始订阅者应跳过带此
    字段的帧（它只用于回放/实时切换时的顺序对齐，不是业务事件）。"""

    SESSION_REPLAY_MAX_LEN = 1000
    """Replay log length cap; older events are trimmed on append.

    回放日志长度上限；追加时自动裁掉最旧的事件。"""

    _SESSION_EVENT_CHECKPOINT = "agentscope:session:event_checkpoint:{sid}"
    _SESSION_EVENT_CHECKPOINT_LOCK = (
        "agentscope:session:event_checkpoint:lock:{sid}"
    )
    SESSION_EVENT_CURSOR_FIELD: Final = "cursor"
    SESSION_EVENT_CHECKPOINT_LOCK_TTL_SECS = 30

    @classmethod
    def session_events(cls, session_id: str) -> str:
        """Replay log + live channel key for a session.

        会话的回放日志 + 实时频道共用的 key。

        Raw subscribers should skip frames carrying SESSION_BARRIER_FIELD.

        直接订阅原始频道的消费者应跳过携带 SESSION_BARRIER_FIELD 的帧。
        """
        return cls._SESSION_EVENTS.format(sid=session_id)

    @classmethod
    def session_event_checkpoint(cls, session_id: str) -> str:
        """Registry namespace for the persisted replay cursor.

        存放持久化回放游标的注册表命名空间。"""
        return cls._SESSION_EVENT_CHECKPOINT.format(sid=session_id)

    @classmethod
    def session_event_checkpoint_lock(cls, session_id: str) -> str:
        """Lock pairing a persisted message snapshot with its cursor.

        用于把"持久化的消息快照"与其"游标"配对写入的锁。"""
        return cls._SESSION_EVENT_CHECKPOINT_LOCK.format(sid=session_id)

    # ------------------------------------------------------------------
    # Session run lock
    # 会话运行锁
    # ------------------------------------------------------------------

    _SESSION_LOCK = "agentscope:session:lock:{sid}"

    SESSION_RUN_TTL_SECS = 600
    """Default lock lease for a chat run (10 minutes).

    一次聊天运行的默认锁租期（10 分钟，持有期间自动续租）。"""

    @classmethod
    def session_lock(cls, session_id: str) -> str:
        """Per-session distributed-lock key.

        按会话划分的分布式锁 key（保证同一会话同时只有一个运行）。"""
        return cls._SESSION_LOCK.format(sid=session_id)

    @classmethod
    def session_config_lock(cls, session_id: str) -> str:
        """Serialize partial updates to the same session configuration.

        串行化对同一会话配置的局部更新。"""
        return f"agentscope:session:config:lock:{session_id}"

    # ------------------------------------------------------------------
    # SOP run lock
    # SOP（标准流程）运行锁
    # ------------------------------------------------------------------

    _SOP_LOCK = "agentscope:sop:lock:{sid}"

    @classmethod
    def sop_lock(cls, sop_id: str) -> str:
        """Per-procedure lock, held while a run is opened or the procedure
        deleted. Outermost of the three: procedure, run, session.

        按流程划分的锁，在开启一次运行或删除流程期间持有。
        三级锁的最外层：流程（procedure）→ 运行（run）→ 会话（session）。"""
        return cls._SOP_LOCK.format(sid=sop_id)

    _SOP_RUN_LOCK = "agentscope:sop_run:lock:{rid}"

    SOP_RUN_TTL_SECS = 600
    """Lock lease for a SOP run (10 minutes), renewed while held.

    SOP 运行的锁租期（10 分钟），持有期间自动续租。"""

    _SOP_DISPATCH_NS = "agentscope:sop:dispatch:{sid}"

    SOP_DISPATCH_FIELD = "step"
    """The only field a dispatch namespace holds.

    dispatch 命名空间中唯一的字段名。"""

    @classmethod
    def sop_dispatch(cls, session_id: str) -> str:
        """Registry namespace holding ``"<run id>:<step index>"`` while a
        step's turn is parked in this session. Per session and unleased,
        since a park can wait on a person indefinitely.

        当某步骤的轮次挂起在本会话中时，此注册表命名空间保存
        ``"<run id>:<step index>"``。按会话划分且不设租期——因为
        挂起可能无限期地等待人工处理。"""
        return cls._SOP_DISPATCH_NS.format(sid=session_id)

    @classmethod
    def sop_run_lock(cls, sop_run_id: str) -> str:
        """Per-run lock, taken after the procedure's and before any
        session's.

        按运行划分的锁；加锁顺序在流程锁之后、任何会话锁之前。"""
        return cls._SOP_RUN_LOCK.format(rid=sop_run_id)

    # ------------------------------------------------------------------
    # Session inbox
    # 会话收件箱
    # ------------------------------------------------------------------

    _INBOX = "agentscope:inbox:{sid}"
    _INBOX_LOCK = "agentscope:inbox:lock:{sid}"
    _INBOX_CONSUMER = "agentscope:inbox:consumer:{sid}"

    INBOX_LOCK_TTL_SECS = 30
    """Lease for the inbox hand-off lock. The critical sections it
    guards are a single queue op plus a single registry op, so a lease
    this short only ever matters when a process dies inside one.

    收件箱交接锁的租期。它守护的临界区只有"一次队列操作 + 一次注册表
    操作"，所以这么短的租期只在进程恰好死在临界区内时才起作用。"""

    INBOX_CONSUMER_FIELD = "running"
    """Field name inside the per-session inbox-consumer registry.

    按会话划分的"收件箱消费者"注册表内部的字段名。"""

    @classmethod
    def inbox(cls, session_id: str) -> str:
        """Per-session inbox drain-queue key.

        按会话划分的收件箱排空队列 key。"""
        return cls._INBOX.format(sid=session_id)

    @classmethod
    def inbox_lock(cls, session_id: str) -> str:
        """Per-session lock serialising inbox hand-off.

        串行化收件箱交接的会话级锁。

        Held only around two tiny critical sections — the producer's
        "push then read consumer flag" and the consumer's "drain then
        clear consumer flag". Making those two mutually exclusive is
        what stops an entry pushed just as a run finishes from being
        both missed by that run and skipped by the producer's wake-up
        decision.

        仅在两个极小的临界区外围持有——生产者的"先 push 再读消费者
        标志"，以及消费者的"先 drain 再清消费者标志"。让这两段互斥，
        才能避免"恰好在运行结束瞬间 push 进来的条目"既被该运行错过、
        又被生产者的唤醒判断跳过（即消息丢失竞态）。
        """
        return cls._INBOX_LOCK.format(sid=session_id)

    @classmethod
    def inbox_consumer(cls, session_id: str) -> str:
        """Per-session registry recording whether a run is currently
        consuming this inbox.

        记录"当前是否有运行正在消费此收件箱"的会话级注册表。

        Deliberately **not** derived from
        :meth:`session_lock` — the lock is still held while a finished
        run persists its state, and during that window no further drain
        will happen, so producers must already treat the session as
        having no consumer.

        刻意**不**从 :meth:`session_lock` 推导——运行结束后持久化状态
        期间锁仍被持有，而那个窗口内不会再发生 drain，因此生产者必须
        提前把该会话视为"没有消费者"。
        """
        return cls._INBOX_CONSUMER.format(sid=session_id)

    # ------------------------------------------------------------------
    # Session user-input queue
    # 会话用户输入队列
    # ------------------------------------------------------------------
    # These keys intentionally use ``session_id`` rather than ``user_id``.
    # This relies on storage assigning globally unique session ids and on
    # every public queue endpoint enforcing session ownership before access.
    # Revisit the key shape if a storage backend ever accepts caller-chosen
    # session ids.
    #
    # 这些 key 刻意使用 ``session_id`` 而非 ``user_id``。前提是存储层
    # 分配全局唯一的会话 id，且每个公开队列端点在访问前都校验会话
    # 归属。如果将来某个存储后端允许调用方自选会话 id，需要重新审视
    # 这里的 key 形态。

    _CHAT_INPUTS = "agentscope:chat:inputs:{sid}"
    _CHAT_INPUT_DISPATCH_LOCK = "agentscope:chat:inputs:lock:{sid}"
    _CHAT_INPUT_MUTATION_LOCK = "agentscope:chat:inputs:mutation:{sid}"
    _CHAT_INPUT_PENDING_REGISTRY = "agentscope:chat:pending"
    _CHAT_INPUT_INFLIGHT_REGISTRY = "agentscope:chat:inflight"
    _CHAT_ACTIVE_REPLY_REGISTRY = "agentscope:chat:active_reply"
    _CHAT_INPUT_RECOVERY_LOCK = "agentscope:chat:recovery:lock"
    _CHAT_INPUT_RECOVERY_STATE = "agentscope:chat:recovery:state"
    _CHAT_INPUT_USER_QUOTA_LOCK = "agentscope:chat:quota:lock:{uid}"

    CHAT_INPUT_MAX_LEN: Final = 100
    """Maximum number of pending ordinary user turns per session.

    每个会话待处理普通用户轮次的数量上限。"""

    CHAT_INPUT_USER_MAX_LEN: Final = 500
    """Maximum pending/in-flight ordinary turns owned by one user.

    单个用户名下待处理/执行中普通轮次的总量上限。"""

    CHAT_INPUT_MUTATION_TTL_SECS: Final = 10
    """Crash lease for short queue mutations.

    短队列变更操作的崩溃兜底租期。"""

    CHAT_INPUT_DISPATCH_TTL_SECS: Final = 30
    """Renewed claim-pump lease; bounds hard-crash queue stalls.

    可续租的"认领-泵送"租期；限定进程硬崩溃导致的队列停滞时长。"""

    CHAT_INPUT_MUTATION_TIMEOUT_SECS: Final = 2.0
    """Maximum foreground wait for a queue mutation lock.

    前台请求等待队列变更锁的最长时间。"""

    CHAT_INPUT_RECOVERY_LOCK_TIMEOUT_SECS: Final = 0.1
    """Maximum recovery-sweep wait for one session mutation lock.

    恢复扫描等待单个会话变更锁的最长时间。"""

    CHAT_INPUT_MAX_ATTEMPTS: Final = 3
    """Maximum pre-execution persistence attempts before terminal failure.

    执行前持久化的最大尝试次数，超过即判定为终态失败。"""

    CHAT_INPUT_RETRY_SECS: Final = 1.0
    """Initial retry backoff; multiplied by the failed attempt count.

    初始重试退避时长；乘以已失败次数得到实际等待。"""

    @classmethod
    def chat_input_payloads(cls, session_id: str) -> str:
        """Return the session-local registry of complete input payloads.

        返回存放完整输入载荷的会话本地注册表。"""
        return f"agentscope:chat:payloads:{session_id}"

    @classmethod
    def chat_input_cancellations(cls, session_id: str) -> str:
        """Return cancellation receipts retained through safe collection.

        返回取消回执注册表；回执保留到被安全回收为止。"""
        return f"agentscope:chat:cancellations:{session_id}"

    @classmethod
    def chat_submissions(cls, session_id: str) -> str:
        """Return submission leases and retained execution receipts.

        返回提交租约及保留的执行回执所在的注册表。"""
        return f"agentscope:chat:submissions:{session_id}"

    CHAT_SUBMISSION_LEASE_SECS: Final = 600
    CHAT_RECEIPT_RETENTION_SECS: Final = 3600
    CHAT_RECEIPT_COLLECTION_TIMEOUT_SECS: Final = 1.0
    CHAT_RECEIPT_QUERY_TIMEOUT_SECS: Final = 0.2
    CHAT_RECEIPT_SESSION_MAX_LEN: Final = 1024
    CHAT_RECEIPT_USER_MAX_LEN: Final = 8192

    @classmethod
    def chat_input_claim(cls, session_id: str) -> str:
        """Return the session-local durable claim registry.

        返回会话本地的持久化认领（claim）注册表。"""
        return f"agentscope:chat:claim:{session_id}"

    @classmethod
    def chat_input_user_sessions(cls, user_id: str) -> str:
        """Return sessions requiring a live queue or receipt quota check.

        返回需要进行活跃队列或回执配额检查的会话集合。"""
        return f"agentscope:chat:user_sessions:{user_id}"

    @classmethod
    def chat_idle_receipt_counts(cls, user_id: str) -> str:
        """Return retained receipt slot counts for one user's idle queues.

        返回某用户各空闲队列中保留回执所占槽位的计数。"""
        return f"agentscope:chat:idle_receipt_counts:{user_id}"

    @classmethod
    def chat_inputs(cls, session_id: str) -> str:
        """Return the FIFO key for ordinary user turns.

        返回普通用户轮次的 FIFO 队列 key。

        Args:
            session_id (`str`):
                Session that owns the queue.
                队列所属的会话。

        Returns:
            `str`:
                Per-session pending-input queue key.
                按会话划分的待处理输入队列 key。
        """
        return cls._CHAT_INPUTS.format(sid=session_id)

    @classmethod
    def chat_input_dispatch_lock(cls, session_id: str) -> str:
        """Return the cross-process queue-dispatch mutex key.

        返回跨进程的队列派发互斥锁 key。

        Args:
            session_id (`str`):
                Session whose queue drain must be serialized.
                需要串行化队列排空的会话。

        Returns:
            `str`:
                Per-session dispatch-lock key.
                按会话划分的派发锁 key。
        """
        return cls._CHAT_INPUT_DISPATCH_LOCK.format(sid=session_id)

    @classmethod
    def chat_input_mutation_lock(cls, session_id: str) -> str:
        """Return the short-lived queue-mutation mutex key.

        返回短生命周期的队列变更互斥锁 key。

        Args:
            session_id (`str`):
                Session whose pending queue may be changed.
                待处理队列可能被修改的会话。

        Returns:
            `str`:
                Per-session mutation-lock key.
                按会话划分的变更锁 key。
        """
        return cls._CHAT_INPUT_MUTATION_LOCK.format(sid=session_id)

    @classmethod
    def chat_input_pending_registry(cls) -> str:
        """Return the index for pending inputs and retained receipts.

        返回待处理输入与保留回执的索引。

        Returns:
            `str`:
                Global pending-session registry key.
                全局"待处理会话"注册表 key。
        """
        return cls._CHAT_INPUT_PENDING_REGISTRY

    @classmethod
    def chat_input_inflight_registry(cls) -> str:
        """Return the registry key for durably claimed turns.

        返回已被持久化认领的轮次所在的注册表 key。

        Returns:
            `str`:
                Global per-session in-flight claim registry key.
                全局的按会话划分的"执行中认领"注册表 key。
        """
        return cls._CHAT_INPUT_INFLIGHT_REGISTRY

    @classmethod
    def chat_active_reply_registry(cls) -> str:
        """Return the registry containing each session's active reply id.

        返回记录各会话当前活跃回复 id 的注册表。

        Returns:
            `str`:
                Global registry mapping session ids to active reply ids.
                会话 id → 活跃回复 id 的全局注册表 key。
        """
        return cls._CHAT_ACTIVE_REPLY_REGISTRY

    @classmethod
    def chat_input_user_quota_lock(cls, user_id: str) -> str:
        """Return the per-user pending-turn quota mutex key.

        返回按用户划分的待处理轮次配额互斥锁 key。

        Args:
            user_id (`str`):
                User whose aggregate quota check must be serialized.
                需要串行化总量配额检查的用户。

        Returns:
            `str`:
                Per-user quota-lock key.
                按用户划分的配额锁 key。
        """
        return cls._CHAT_INPUT_USER_QUOTA_LOCK.format(uid=user_id)

    @classmethod
    def chat_input_recovery_lock(cls) -> str:
        """Return the cluster-wide recovery-sweep mutex key.

        返回集群级恢复扫描互斥锁 key。

        Returns:
            `str`:
                Recovery leadership lock key.
                恢复扫描"领导权"锁 key。
        """
        return cls._CHAT_INPUT_RECOVERY_LOCK

    @classmethod
    def chat_input_recovery_state(cls) -> str:
        """Return the recovery leadership metadata registry key.

        返回恢复扫描领导权元数据的注册表 key。

        Returns:
            `str`:
                Registry key containing recovery owner and expiry fields.
                包含恢复负责人及过期时间字段的注册表 key。
        """
        return cls._CHAT_INPUT_RECOVERY_STATE

    # ------------------------------------------------------------------
    # Run trigger queue (wakeup / resume)
    # 运行触发队列（唤醒 / 恢复）
    # ------------------------------------------------------------------

    _WAKEUP_QUEUE = "agentscope:wakeups"
    _WAKEUP_SIGNAL = "agentscope:wakeup_signal"

    @classmethod
    def wakeup_queue(cls) -> str:
        """Shared run-trigger queue key.

        共享的运行触发队列 key（持久，保证任务不丢）。"""
        return cls._WAKEUP_QUEUE

    @classmethod
    def wakeup_signal(cls) -> str:
        """Shared signal channel that nudges dispatchers to drain.

        共享信号频道，用于"轻推"各调度器去排空队列（瞬时，可错过）。"""
        return cls._WAKEUP_SIGNAL

    # ------------------------------------------------------------------
    # Cross-process cancel
    # 跨进程取消
    # ------------------------------------------------------------------

    _SESSION_CANCEL = "agentscope:session:cancel"
    _TASK_CANCEL = "agentscope:task:cancel"
    _SESSION_INTERRUPT = "agentscope:session:interrupt"

    @classmethod
    def session_cancel_channel(cls) -> str:
        """Global session-cancel broadcast channel.

        全局会话取消广播频道。"""
        return cls._SESSION_CANCEL

    @classmethod
    def task_cancel_channel(cls) -> str:
        """Single-task cancel broadcast channel.

        单个后台任务的取消广播频道。"""
        return cls._TASK_CANCEL

    @classmethod
    def session_interrupt_channel(cls) -> str:
        """Global session-interrupt broadcast channel.

        全局会话中断广播频道。

        Used by the interrupt API endpoint to request graceful
        interruption of a running agent.  Separate from
        ``session_cancel_channel`` (which is used for hard-cancel on
        session deletion).

        由中断 API 端点使用，请求对运行中的 agent 做优雅中断。
        与 ``session_cancel_channel`` 分开（后者用于删除会话时的
        硬取消）。
        """
        return cls._SESSION_INTERRUPT

    # ------------------------------------------------------------------
    # Background task registry
    # 后台任务注册表
    # ------------------------------------------------------------------

    _BG_TASKS = "agentscope:bg_tasks:{sid}"

    BG_TASKS_TTL_SECS = 86400
    """Fallback TTL for the per-session BG task registry (24 h).

    会话级后台任务注册表的兜底 TTL（24 小时）。"""

    @classmethod
    def bg_tasks(cls, session_id: str) -> str:
        """Per-session background task registry key.

        按会话划分的后台任务注册表 key。"""
        return cls._BG_TASKS.format(sid=session_id)

    @staticmethod
    def bg_task_records(user_id: str) -> str:
        """Shared running and terminal background task metadata per user.

        按用户共享的运行中/终态后台任务元数据。"""
        return f"agentscope:bg_task_records:{user_id}"

    @staticmethod
    def bg_task_records_lock(user_id: str) -> str:
        """Serialize terminal-state retention across a user's workers.

        在同一用户的多个 worker 之间串行化终态保留操作。"""
        return f"agentscope:bg_task_records_lock:{user_id}"

    # ------------------------------------------------------------------
    # Knowledge-base indexing pipeline
    # 知识库索引流水线
    # ------------------------------------------------------------------

    _INDEX_TASKS_QUEUE = "agentscope:index:tasks"
    _INDEX_TASKS_SIGNAL = "agentscope:index:tasks:wake"

    @classmethod
    def index_tasks_queue(cls) -> str:
        """Shared, durable index-task queue.

        共享的持久化索引任务队列。

        The producer-side
        :class:`~agentscope.app._service.KnowledgeBaseService`
        ``queue_push``\\ es here through
        :func:`~agentscope.app._bus_ops.enqueue_index_task`; the
        consumer-side
        :class:`~agentscope.app._service.IndexTaskConsumer`
        ``queue_drain``\\ s it on each signal — plus once eagerly on
        consumer start-up so tasks queued while every worker was down
        are picked up immediately.

        生产端 :class:`~agentscope.app._service.KnowledgeBaseService`
        通过 :func:`~agentscope.app._bus_ops.enqueue_index_task` 向这里
        ``queue_push``；消费端
        :class:`~agentscope.app._service.IndexTaskConsumer` 每收到一次
        信号就 ``queue_drain`` 一次——并且在消费者启动时立即主动排空
        一次，确保所有 worker 下线期间入队的任务能被马上捡起。
        """
        return cls._INDEX_TASKS_QUEUE

    @classmethod
    def index_tasks_signal(cls) -> str:
        """Shared pub/sub channel that nudges every running index-task
        consumer to drain the queue.

        共享 pub/sub 频道，轻推所有运行中的索引任务消费者去排空队列。

        Payload is opaque — only its arrival matters. Redis pub/sub is
        fire-and-forget, so a published signal does not guarantee
        delivery; the durable queue keeps work safe in case every
        subscriber happens to be offline.

        载荷内容不重要——只有"信号到达"本身有意义。Redis pub/sub 是
        即发即弃的，发出的信号不保证送达；持久化队列保证即使所有
        订阅者恰好都离线，任务也不会丢。
        """
        return cls._INDEX_TASKS_SIGNAL

    # ------------------------------------------------------------------
    # Schedules. Only the node that owns the timers reconciles them;
    # every node publishes here after writing a schedule to storage.
    #
    # 定时计划。只有持有计时器的节点负责调和（reconcile）；任何节点
    # 把计划写入存储后都往这里发布一条通知。
    # ------------------------------------------------------------------

    _SCHEDULE_LIFECYCLE = "agentscope:schedule:lifecycle"

    @classmethod
    def schedule_lifecycle(cls) -> str:
        """Pub/sub channel that nudges the timer-owning node to
        reconcile its schedule jobs against storage.

        pub/sub 频道，轻推持有计时器的节点将其计划任务与存储中的
        记录进行调和。"""
        return cls._SCHEDULE_LIFECYCLE

    # ------------------------------------------------------------------
    # Channels. A reply never travels through the bus: delivery is plain
    # REST, so the node running the agent sends it directly. What does
    # cross nodes is coordination — reconcile nudges, the status
    # heartbeat that lets a connection-free replica answer, and the
    # per-chat buffers.
    #
    # 渠道（Channels）。回复消息从不经过总线：投递走普通 REST，由
    # 运行 agent 的节点直接发送。真正跨节点的是"协调"——调和本地
    # 轻推信号、让没有连接的副本也能应答的状态心跳、以及按聊天
    # 划分的媒体缓冲。
    # ------------------------------------------------------------------

    _CHANNEL_CREDENTIAL_BINDING = "agentscope:channel:binding"

    CREDENTIAL_BINDING_FIELD = "record"
    """Field holding the serialised binding session.

    存放序列化后的凭证绑定会话的字段名。"""

    CREDENTIAL_BINDING_CLAIM_TTL_SECS = 300
    """How long obtained credentials stay claimable. Short on purpose —
    they sit here in the clear until the channel is created.

    已获取凭证可被认领的时长。刻意设得很短——在渠道创建完成前，
    凭证以明文形式暂存在这里。"""

    @classmethod
    def channel_credential_binding(cls, binding_id: str) -> str:
        """Registry namespace holding one credential-binding session.

        存放单个凭证绑定会话的注册表命名空间。"""
        return f"{cls._CHANNEL_CREDENTIAL_BINDING}:{binding_id}"

    _CHANNEL_LIFECYCLE = "agentscope:channel:lifecycle"
    _CHANNEL_LIVENESS = "agentscope:channel:liveness:{cid}"
    _CHANNEL_MEDIA = "agentscope:channel:media:{cid}:{chat}:{uid}"
    _CHANNEL_SEEN_CHATS = "agentscope:channel:seen_chats:{cid}"

    CHANNEL_APPROVAL_CLAIM_TTL_SECS = 86400
    """Maximum lifetime of a one-shot approval decision claim.

    一次性审批决定认领的最长存活时间。"""

    @classmethod
    def channel_lifecycle(cls) -> str:
        """Pub/sub channel that nudges every node to reconcile its
        running channel instances against storage.

        pub/sub 频道，轻推每个节点将其运行中的渠道实例与存储进行调和。"""
        return cls._CHANNEL_LIFECYCLE

    @classmethod
    def channel_liveness(cls, channel_id: str) -> str:
        """Per-channel per-node status heartbeat namespace.

        按渠道、按节点划分的状态心跳命名空间。"""
        return cls._CHANNEL_LIVENESS.format(cid=channel_id)

    @classmethod
    def channel_media_buffer(
        cls,
        channel_id: str,
        chat_id: str,
        user_id: str,
    ) -> str:
        """Queue key buffering media until the next text message.

        缓冲媒体消息直到下一条文本消息到来的队列 key。"""
        return cls._CHANNEL_MEDIA.format(
            cid=channel_id,
            chat=chat_id,
            uid=user_id,
        )

    @classmethod
    def channel_seen_chats(cls, channel_id: str) -> str:
        """Registry namespace of chat_ids the bot has been messaged in.

        记录机器人收到过消息的 chat_id 集合的注册表命名空间。"""
        return cls._CHANNEL_SEEN_CHATS.format(cid=channel_id)

    @classmethod
    def channel_session_requesters(cls, session_id: str) -> str:
        """Registry mapping reply IDs to their platform requester.

        回复 ID → 平台请求者 的映射注册表。"""
        return f"agentscope:channel:requesters:{session_id}"

    @classmethod
    def channel_session_approvals(cls, session_id: str) -> str:
        """Map approval tokens to complete records within one session.

        在单个会话内，审批令牌 → 完整审批记录 的映射。"""
        return f"agentscope:channel:approvals:{session_id}"

    @classmethod
    def channel_approval_claim(
        cls,
        approval_id: str,
    ) -> str:
        """Atomic decision claim for one opaque approval id.

        针对单个不透明审批 id 的原子性决定认领。"""
        return f"agentscope:channel:approval-claim:{approval_id}"
