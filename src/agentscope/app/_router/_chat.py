# -*- coding: utf-8 -*-
"""Chat router — fire-and-forget trigger for chat runs.

聊天路由 —— 聊天运行的"即发即弃"触发器。

The endpoint no longer returns an SSE stream. Instead, it kicks off a
chat run as a background task and returns immediately. Events produced
by the run are published to the message bus and delivered to the
frontend via the long-lived ``GET /sessions/{sid}/stream`` SSE
connection provided by the session router.

本端点不再返回 SSE 流，而是把聊天运行作为后台任务启动后立即返回。
运行产生的事件发布到消息总线，再由会话路由提供的长连接
``GET /sessions/{sid}/stream`` SSE 通道送达前端。

Three trigger paths, deliberately asymmetric:

三条触发路径，刻意设计成不对称的：

- **New user message(s)** are appended to a per-session FIFO and drained
  by :class:`WakeupDispatcher`, one complete reply at a time.

  **新用户消息**追加进按会话划分的 FIFO 队列，由
  :class:`WakeupDispatcher` 逐条排空，一次只跑一个完整回复。

- **HITL results** (``UserConfirmResultEvent`` /
  ``ExternalExecutionResultEvent``) are *enqueued* onto the shared
  run-trigger queue and drained by the single
  :class:`WakeupDispatcher`. Routing the resume through the queue keeps
  the dispatcher the sole spawn site, so a resume can never collide with
  the worker's still-finishing parked run (the old 409 race) — the
  dispatcher serialises them.

  **人工介入（HITL）结果**（``UserConfirmResultEvent`` /
  ``ExternalExecutionResultEvent``）被*入队*到共享的运行触发队列，
  由唯一的 :class:`WakeupDispatcher` 排空。让恢复也走队列，使调度器
  成为唯一的运行启动点——恢复永远不会与 worker 尚在收尾的挂起运行
  相撞（旧版 409 竞态），调度器会把它们串行化。
"""
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Path, Query, status

from ..deps import (
    get_chat_run_registry,
    get_chat_service,
    get_current_user_id,
    get_message_bus,
    get_storage,
)
from ._schema import (
    ChatQueueResponse,
    ChatRequest,
    ChatTriggerResponse,
    ReorderChatQueueRequest,
    SteerChatQueueItemRequest,
    UpdateChatQueueItemRequest,
)
from .._manager import ChatRunRegistry
from .._service import (
    ChatService,
    SessionProjection,
    SubagentHitlProjector,
)
from ..message_bus import MessageBus, MessageBusKeys
from ..storage import SessionRecord, StorageBase
from .._bus_ops import (
    ChatSubmissionConflictError,
    cancel_chat_submission,
    create_chat_submission,
    ChatQueueBusyError,
    ChatQueueFullError,
    ChatSteeringUnavailableError,
    delete_chat_input,
    enqueue_chat_input,
    enqueue_run_trigger,
    list_chat_inputs,
    reorder_chat_inputs,
    steer_chat_input,
    update_chat_input,
)
from ...event import UserConfirmResultEvent, ExternalExecutionResultEvent
from ...message import Msg

chat_router = APIRouter(
    prefix="/chat",
    tags=["chat"],
    responses={404: {"description": "Not found"}},
)


async def _ensure_session(
    storage: StorageBase,
    user_id: str,
    agent_id: str,
    session_id: str,
) -> SessionRecord:
    """Ensure the caller owns the target session before queue access.

    访问队列前，先确认调用者拥有目标会话。

    Args:
        storage (`StorageBase`):
            Persistent session storage.
            持久化会话存储。
        user_id (`str`):
            Authenticated user that must own the session.
            必须拥有该会话的已认证用户。
        agent_id (`str`):
            Agent that must own the session.
            必须拥有该会话的 agent。
        session_id (`str`):
            Session to validate.
            待校验的会话。

    Raises:
        `HTTPException`:
            HTTP 404 when the session does not exist for this owner.
            该归属下会话不存在时返回 HTTP 404。
    """
    session = await storage.get_session(user_id, agent_id, session_id)
    if session is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Session '{session_id}' not found.",
        )
    return session


@chat_router.post("/submissions")
async def create_submission(
    agent_id: str,
    session_id: str,
    user_id: str = Depends(get_current_user_id),
    storage: StorageBase = Depends(get_storage),
    message_bus: MessageBus = Depends(get_message_bus),
) -> dict:
    """Reserve an expiring identity before sending a voice input.

    发送语音输入前，先预留一个会过期的提交身份（submission）。
    """
    await _ensure_session(storage, user_id, agent_id, session_id)
    try:
        return await create_chat_submission(
            message_bus,
            user_id,
            session_id,
            agent_id,
        )
    except ChatQueueFullError as exc:
        raise HTTPException(status_code=429, detail=str(exc)) from exc
    except ChatQueueBusyError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc


@chat_router.post("/submissions/{submission_id}/cancel")
async def cancel_submission(
    submission_id: UUID,
    agent_id: str,
    session_id: str,
    user_id: str = Depends(get_current_user_id),
    storage: StorageBase = Depends(get_storage),
    message_bus: MessageBus = Depends(get_message_bus),
    chat_service: ChatService = Depends(get_chat_service),
) -> dict:
    """Fence an unstarted submission or identify work still to interrupt.

    拦截尚未开始的提交，或找出仍需中断的运行。

    A started response can include the recovered reply_id for a targeted
    interrupt. An unknown response means the parked reply has no durable
    submission binding and its cancellation could not be confirmed.

    返回 started 时可附带找回的 reply_id，供定向中断使用；返回
    unknown 表示挂起的回复没有持久化的提交绑定，无法确认其已取消。
    """
    session = await storage.get_session(user_id, agent_id, session_id)
    if session is None:
        raise HTTPException(
            status_code=404,
            detail={
                "code": "session_not_found",
                "message": f"Session '{session_id}' not found.",
            },
        )
    try:
        result = await cancel_chat_submission(
            message_bus,
            user_id,
            session_id,
            agent_id,
            str(submission_id),
        )
        if result is not None:
            return result
        # A process-local receipt may have disappeared while the tool call
        # remains parked. Check storage after releasing the queue lock.
        # 进程本地的回执可能已消失，而工具调用仍处于挂起状态。
        # 释放队列锁后再去存储里查一次。
        saved = await chat_service.input_result(
            user_id,
            session_id,
            agent_id,
            None,
            submission_id=str(submission_id),
        )
        if saved["state"] == "reply":
            return {
                "state": "started",
                "reply_id": saved["reply_id"],
                "queue_item_id": None,
            }
        if saved["state"] == "unknown":
            return {"state": "unknown", "queue_item_id": None}
        return {"state": "cancelled", "queue_item_id": None}
    except ChatQueueBusyError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except LookupError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@chat_router.get(
    "/queue",
    response_model=ChatQueueResponse,
    summary="List editable pending user turns",
)
async def get_chat_queue(
    agent_id: Annotated[
        str,
        Query(description="Agent that owns the target session."),
    ],
    session_id: Annotated[
        str,
        Query(description="Session whose pending FIFO should be listed."),
    ],
    user_id: str = Depends(get_current_user_id),
    storage: StorageBase = Depends(get_storage),
    message_bus: MessageBus = Depends(get_message_bus),
) -> ChatQueueResponse:
    """Return ordinary user turns that have not begun execution.

    返回尚未开始执行的普通用户轮次（排队列表）。

    Args:
        agent_id (`str`):
            Agent that owns the target session.
            拥有目标会话的 agent。
        session_id (`str`):
            Session whose editable pending FIFO should be returned.
            要返回其可编辑待处理 FIFO 的会话。
        user_id (`str`):
            Injected authenticated user id.
            注入的已认证用户 id。
        storage (`StorageBase`):
            Injected persistent session storage.
            注入的持久化会话存储。
        message_bus (`MessageBus`):
            Injected message bus containing the pending FIFO.
            注入的消息总线（待处理 FIFO 存于其中）。

    Returns:
        `ChatQueueResponse`:
            Complete editable pending queue in FIFO order.
            按 FIFO 顺序返回完整的可编辑待处理队列。

    Raises:
        `HTTPException`:
            HTTP 404 if the session is not owned by the caller.
            会话不属于调用者时返回 HTTP 404。
    """
    await _ensure_session(storage, user_id, agent_id, session_id)
    items = await list_chat_inputs(message_bus, session_id)
    return ChatQueueResponse(items=items)


@chat_router.patch(
    "/queue/order",
    response_model=ChatQueueResponse,
    summary="Reorder editable pending user turns",
)
async def reorder_chat_queue(
    request: ReorderChatQueueRequest,
    user_id: str = Depends(get_current_user_id),
    storage: StorageBase = Depends(get_storage),
    message_bus: MessageBus = Depends(get_message_bus),
) -> ChatQueueResponse:
    """Apply an exact FIFO permutation, rejecting stale snapshots.

    应用一个精确的 FIFO 重排序，拒绝过期的快照。

    Args:
        request (`ReorderChatQueueRequest`):
            Target session and exact desired pending-item permutation.
            目标会话及期望的待处理条目精确排列。
        user_id (`str`):
            Injected authenticated user id.
            注入的已认证用户 id。
        storage (`StorageBase`):
            Injected persistent session storage.
            注入的持久化会话存储。
        message_bus (`MessageBus`):
            Injected message bus containing the pending FIFO.
            注入的消息总线（待处理 FIFO 存于其中）。

    Returns:
        `ChatQueueResponse`:
            Complete editable queue after reordering.
            重排序后的完整可编辑队列。

    Raises:
        `HTTPException`:
            HTTP 404 if the session is not owned by the caller, HTTP 409
            for a stale or invalid permutation, or HTTP 503 when the queue
            mutation lock cannot be acquired promptly.
            会话不属于调用者返回 404；排列过期或非法返回 409；
            队列变更锁无法及时获取返回 503。
    """
    await _ensure_session(
        storage,
        user_id,
        request.agent_id,
        request.session_id,
    )
    try:
        items = await reorder_chat_inputs(
            message_bus,
            user_id,
            request.session_id,
            request.agent_id,
            request.item_ids,
        )
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(exc),
        ) from exc
    except ChatQueueBusyError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=str(exc),
        ) from exc
    return ChatQueueResponse(items=items)


@chat_router.post(
    "/queue/{item_id}/steer",
    response_model=ChatQueueResponse,
    summary="Steer an active reply with one pending user turn",
)
async def steer_chat_queue_item(
    item_id: Annotated[
        str,
        Path(description="Stable id of the pending item to inject."),
    ],
    request: SteerChatQueueItemRequest,
    user_id: str = Depends(get_current_user_id),
    storage: StorageBase = Depends(get_storage),
    message_bus: MessageBus = Depends(get_message_bus),
) -> ChatQueueResponse:
    """Reserve a pending item for non-interrupting reply steering.

    预留一个待处理条目，用于"不打断当前回复"的转向注入（steer）。

    Args:
        item_id (`str`):
            Stable id of the pending item to inject.
            要注入的待处理条目的稳定 id。
        request (`SteerChatQueueItemRequest`):
            Target session, agent, and active reply id.
            目标会话、agent 及当前活跃回复 id。
        user_id (`str`):
            Injected authenticated user id.
            注入的已认证用户 id。
        storage (`StorageBase`):
            Injected persistent session storage.
            注入的持久化会话存储。
        message_bus (`MessageBus`):
            Injected message bus containing queue and active-reply state.
            注入的消息总线（存有队列与活跃回复状态）。

    Returns:
        `ChatQueueResponse`:
            Complete queue snapshot with the selected item steering.
            完整队列快照，所选条目已标记为转向中。

    Raises:
        `HTTPException`:
            HTTP 404 for a missing session, HTTP 409 for a stale reply or
            started item, or HTTP 503 when the queue is busy.
            会话不存在返回 404；回复已过期或条目已开始执行返回 409；
            队列忙碌返回 503。
    """
    await _ensure_session(
        storage,
        user_id,
        request.agent_id,
        request.session_id,
    )
    try:
        items = await steer_chat_input(
            message_bus,
            user_id,
            request.session_id,
            request.agent_id,
            item_id,
            request.reply_id,
        )
    except (LookupError, ChatSteeringUnavailableError) as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(exc),
        ) from exc
    except ChatQueueBusyError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=str(exc),
        ) from exc
    return ChatQueueResponse(items=items)


@chat_router.patch(
    "/queue/{item_id}",
    response_model=ChatQueueResponse,
    summary="Edit one pending user turn",
)
async def update_chat_queue_item(
    item_id: Annotated[
        str,
        Path(description="Stable id of the pending item to update."),
    ],
    request: UpdateChatQueueItemRequest,
    user_id: str = Depends(get_current_user_id),
    storage: StorageBase = Depends(get_storage),
    message_bus: MessageBus = Depends(get_message_bus),
) -> ChatQueueResponse:
    """Replace a pending item; started items produce HTTP 409.

    替换一个待处理条目；已开始执行的条目返回 HTTP 409。

    Args:
        item_id (`str`):
            Stable id of the pending item to update.
            要更新的待处理条目的稳定 id。
        request (`UpdateChatQueueItemRequest`):
            Target session and replacement message payload.
            目标会话及替换用的消息载荷。
        user_id (`str`):
            Injected authenticated user id.
            注入的已认证用户 id。
        storage (`StorageBase`):
            Injected persistent session storage.
            注入的持久化会话存储。
        message_bus (`MessageBus`):
            Injected message bus containing the pending FIFO.
            注入的消息总线（待处理 FIFO 存于其中）。

    Returns:
        `ChatQueueResponse`:
            Complete editable queue after the update.
            更新后的完整可编辑队列。

    Raises:
        `HTTPException`:
            HTTP 404 if the session is not owned by the caller, HTTP 409
            if the item is no longer pending, or HTTP 503 if the queue is
            busy.
            会话不属于调用者返回 404；条目已不在待处理状态返回 409；
            队列忙碌返回 503。
    """
    await _ensure_session(
        storage,
        user_id,
        request.agent_id,
        request.session_id,
    )
    try:
        items = await update_chat_input(
            message_bus,
            user_id,
            request.session_id,
            request.agent_id,
            item_id,
            request.input,
        )
    except LookupError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(exc),
        ) from exc
    except ChatQueueBusyError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=str(exc),
        ) from exc
    return ChatQueueResponse(items=items)


@chat_router.delete(
    "/queue/{item_id}",
    response_model=ChatQueueResponse,
    summary="Delete one pending user turn",
)
async def delete_chat_queue_item(
    item_id: Annotated[
        str,
        Path(description="Stable id of the pending item to delete."),
    ],
    agent_id: Annotated[
        str,
        Query(description="Agent that owns the target session."),
    ],
    session_id: Annotated[
        str,
        Query(description="Session whose pending item should be deleted."),
    ],
    user_id: str = Depends(get_current_user_id),
    storage: StorageBase = Depends(get_storage),
    message_bus: MessageBus = Depends(get_message_bus),
) -> ChatQueueResponse:
    """Cancel pending input idempotently; claimed items produce HTTP 409.

    幂等地取消待处理输入；已被认领的条目返回 HTTP 409。

    Args:
        item_id (`str`):
            Stable id of the pending item to delete.
            要删除的待处理条目的稳定 id。
        agent_id (`str`):
            Agent that owns the target session.
            拥有目标会话的 agent。
        session_id (`str`):
            Session whose pending item should be deleted.
            要删除其待处理条目的会话。
        user_id (`str`):
            Injected authenticated user id.
            注入的已认证用户 id。
        storage (`StorageBase`):
            Injected persistent session storage.
            注入的持久化会话存储。
        message_bus (`MessageBus`):
            Injected message bus containing the pending FIFO.
            注入的消息总线（待处理 FIFO 存于其中）。

    Returns:
        `ChatQueueResponse`:
            Complete editable queue after deletion.
            删除后的完整可编辑队列。

    Raises:
        `HTTPException`:
            HTTP 404 if the session is not owned by the caller, HTTP 409
            if the item is no longer pending, or HTTP 503 if the queue is
            busy.
            会话不属于调用者返回 404；条目已不在待处理状态返回 409；
            队列忙碌返回 503。
    """
    await _ensure_session(storage, user_id, agent_id, session_id)
    try:
        items = await delete_chat_input(
            message_bus,
            user_id,
            session_id,
            agent_id,
            item_id,
        )
    except LookupError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(exc),
        ) from exc
    except ChatQueueBusyError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=str(exc),
        ) from exc
    return ChatQueueResponse(items=items)


@chat_router.post(
    "/",
    response_model=ChatTriggerResponse,
    summary="Trigger a chat run (fire-and-forget)",
)
async def chat(
    request: ChatRequest,
    user_id: str = Depends(get_current_user_id),
    storage: StorageBase = Depends(get_storage),
    chat_service: ChatService = Depends(get_chat_service),
    chat_run_registry: ChatRunRegistry = Depends(get_chat_run_registry),
    message_bus: MessageBus = Depends(get_message_bus),
) -> ChatTriggerResponse:
    """Trigger a chat run for the specified session.

    为指定会话触发一次聊天运行。

    Events produced during the run are published to the message bus and
    delivered to any active ``GET /sessions/{session_id}/stream`` SSE
    subscriber. The caller does **not** receive events from this
    endpoint's response body.

    运行期间产生的事件发布到消息总线，送达任何活跃的
    ``GET /sessions/{session_id}/stream`` SSE 订阅者。调用方**不会**
    从本端点的响应体里收到事件。

    Accepts the same ``input`` payloads as before:

    接受的 ``input`` 载荷与之前相同：

    - ``Msg`` / ``list[Msg]``: new user message(s) — queued FIFO.

      ``Msg`` / ``list[Msg]``：新用户消息 —— 进 FIFO 排队。

    - ``UserConfirmResultEvent`` / ``ExternalExecutionResultEvent``:
      resume a paused tool call (human-in-the-loop) — routed to the
      owning session and enqueued for the dispatcher.

      ``UserConfirmResultEvent`` / ``ExternalExecutionResultEvent``：
      恢复暂停的工具调用（人工介入）—— 路由到归属会话并入队交给调度器。

    - ``None``: continue from current state — spawned directly.

      ``None``：从当前状态继续 —— 直接启动运行。

    Args:
        request (`ChatRequest`):
            JSON body with ``agent_id``, ``session_id``, and ``input``.
            含 ``agent_id``、``session_id``、``input`` 的 JSON 请求体。
        user_id (`str`):
            Injected user id.
            注入的用户 id。
        storage (`StorageBase`):
            Injected persistent storage used to verify session ownership.
            注入的持久化存储，用于校验会话归属。
        chat_service (`ChatService`):
            Injected application-wide chat service.
            注入的应用级聊天服务。
        chat_run_registry (`ChatRunRegistry`):
            Injected per-process chat-run registry.
            注入的进程级聊天运行注册表。
        message_bus (`MessageBus`):
            Injected message bus, used to resolve subagent-confirm
            routing and to enqueue ordinary or resume triggers.
            注入的消息总线，用于解析子 agent 确认的路由，
            以及入队普通触发或恢复触发。

    Returns:
        `ChatTriggerResponse`:
            Reports ``queued`` for an accepted ordinary turn and
            ``started`` for continuation or control triggers.
            普通轮次被接受时返回 ``queued``；继续/控制类触发返回
            ``started``。

    Raises:
        `HTTPException`:
            HTTP 404 if an ordinary-message session is not owned by the
            caller; HTTP 409 for a conflicting direct ``None`` continuation;
            HTTP 429 when a queue quota is full; or HTTP 503 when queue
            mutation is temporarily busy.
            普通消息的会话不属于调用者返回 404；直接 ``None`` 继续
            发生冲突返回 409；队列配额已满返回 429；队列变更暂时
            忙碌返回 503。
    """
    # ------------------------------------------------------------------
    # HITL resume — route to the owning session, then enqueue.
    #
    # HITL 恢复 —— 先路由到归属会话，再入队。
    #
    # A confirmation / external-result POSTed to a *leader* session may
    # actually belong to a team *member*: the leader is the single front
    # door clients talk to. Resolve the owning worker HERE, then enqueue
    # a ``resume`` trigger for that session. The single WakeupDispatcher
    # drains it — spawning under the *worker* session id, serialised
    # behind any still-finishing parked run, so there is no registry
    # collision (no 409) and the leader's run slot is never occupied by
    # the worker's resume.
    #
    # POST 到 *leader* 会话的确认/外部执行结果，可能实际属于团队
    # *成员*：leader 是客户端对话的唯一前门。在这里解析出归属的
    # worker，再为该会话入队一个 ``resume`` 触发器。唯一的
    # WakeupDispatcher 负责排空——以 *worker* 会话 id 启动运行，
    # 串行排在任何尚在收尾的挂起运行之后，因此不会发生注册表冲突
    # （无 409），leader 的运行槽也绝不会被 worker 的恢复占用。
    # ------------------------------------------------------------------
    if isinstance(
        request.input,
        (UserConfirmResultEvent, ExternalExecutionResultEvent),
    ):
        run_session_id = request.session_id
        run_agent_id = request.agent_id
        target = await SubagentHitlProjector.resolve(
            SessionProjection(message_bus),
            request.session_id,
            request.input.reply_id,
        )
        if target is not None:
            run_session_id = target["worker_session_id"]
            run_agent_id = target["worker_agent_id"]

        await enqueue_run_trigger(
            message_bus,
            user_id=user_id,
            session_id=run_session_id,
            agent_id=run_agent_id,
            kind=MessageBusKeys.WAKEUP_KIND_RESUME,
            inputs=request.input,
            client_external_tools=request.client_external_tools,
            client_builtin_tools=request.client_builtin_tools,
        )
        return ChatTriggerResponse(status="started", session_id=run_session_id)

    # Ordinary user turns always enter the per-session FIFO. Using one
    # path for both idle and busy sessions removes the check-then-spawn
    # race and gives rapid submissions a stable order.
    # 普通用户轮次一律进入按会话划分的 FIFO。空闲与忙碌会话走同一
    # 条路径，消除"先检查再启动"的竞态，并让快速连发保持稳定顺序。
    if isinstance(request.input, (Msg, list)):
        session = await _ensure_session(
            storage,
            user_id,
            request.agent_id,
            request.session_id,
        )
        try:
            chat_config = None
            tts_config = None
            if request.mode == "pipeline_voice":
                chat_config, tts_config = await chat_service.pipeline_snapshot(
                    session,
                )
            item = await enqueue_chat_input(
                message_bus,
                user_id=user_id,
                session_id=request.session_id,
                agent_id=request.agent_id,
                inputs=request.input,
                client_external_tools=request.client_external_tools,
                client_builtin_tools=request.client_builtin_tools,
                submission_id=(
                    str(request.submission_id)
                    if request.submission_id is not None
                    else None
                ),
                client_request_id=(
                    str(request.client_request_id)
                    if request.client_request_id is not None
                    else None
                ),
                pipeline_chat_config=chat_config,
                pipeline_tts_config=tts_config,
            )
        except (ChatSubmissionConflictError, LookupError) as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except ChatQueueFullError as exc:
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail=str(exc),
            ) from exc
        except ChatQueueBusyError as exc:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail=str(exc),
            ) from exc
        return ChatTriggerResponse(
            status="queued",
            session_id=request.session_id,
            queue_item_id=item["id"],
        )

    # ------------------------------------------------------------------
    # ``None`` continuation — retain the direct legacy path.
    # ``None`` 继续 —— 保留直接启动的旧路径（不走队列）。
    # ------------------------------------------------------------------
    try:
        task = chat_run_registry.spawn(
            chat_service.run(
                user_id=user_id,
                session_id=request.session_id,
                agent_id=request.agent_id,
                input_msg=request.input,
                client_external_tools=request.client_external_tools,
                client_builtin_tools=request.client_builtin_tools,
            ),
            session_id=request.session_id,
        )
        task.add_done_callback(
            lambda _completed: chat_service.schedule_queue_nudge(
                user_id,
                request.session_id,
                request.agent_id,
            ),
        )
    except RuntimeError as e:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(e),
        ) from e
    return ChatTriggerResponse(
        status="started",
        session_id=request.session_id,
    )
