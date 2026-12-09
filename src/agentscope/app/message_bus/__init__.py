# -*- coding: utf-8 -*-
"""The message bus module — live transport for cross-session messages.

消息总线模块 —— 跨会话消息的实时传输层。

对外导出四个名字：
- ``MessageBus``：抽象基类，定义五组通用原语（队列/日志/广播/锁/注册表）；
- ``InMemoryMessageBus``：纯内存实现，单进程开发/测试用；
- ``RedisMessageBus``：Redis 实现，支持多进程/多节点生产部署；
- ``MessageBusKeys``：应用层业务 key 命名约定的集中登记处。
"""

from ._base import MessageBus
from ._in_memory_message_bus import InMemoryMessageBus
from ._keys import MessageBusKeys
from ._redis_message_bus import RedisMessageBus

__all__ = [
    "InMemoryMessageBus",
    "MessageBus",
    "MessageBusKeys",
    "RedisMessageBus",
]
