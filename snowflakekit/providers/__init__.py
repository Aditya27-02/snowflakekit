"""Worker-ID providers.

Names are imported lazily, so importing this package never imports an
optional dependency (redis, psycopg, asyncpg, PyMySQL, kazoo, etcd3gw).
"""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .asyncpg import AsyncPostgresProvider
    from .base import (
        AsyncWorkerIdProvider,
        CallableProvider,
        Lease,
        SlotTarget,
        StaticProvider,
        WorkerIdProvider,
        WorkerIds,
        as_provider,
        is_async_provider,
        slot_capacity,
        split_slot,
    )
    from .composite import CompositeProvider
    from .env import EnvProvider
    from .etcd import EtcdProvider
    from .hostname import HostnameHashProvider
    from .ip import PrivateIPProvider
    from .k8s import K8sOrdinalProvider
    from .mysql import MYSQL, MySQLProvider
    from .postgres import POSTGRES, PostgresProvider
    from .redis import AsyncRedisProvider, RedisProvider
    from .slots import SlotProvider
    from .sql import SQLITE, SqlDialect, SqlLeaseProvider
    from .zookeeper import ZooKeeperProvider

_EXPORTS: dict[str, str] = {
    "AsyncWorkerIdProvider": "base",
    "CallableProvider": "base",
    "Lease": "base",
    "SlotTarget": "base",
    "StaticProvider": "base",
    "WorkerIdProvider": "base",
    "WorkerIds": "base",
    "as_provider": "base",
    "is_async_provider": "base",
    "slot_capacity": "base",
    "split_slot": "base",
    "EnvProvider": "env",
    "HostnameHashProvider": "hostname",
    "K8sOrdinalProvider": "k8s",
    "PrivateIPProvider": "ip",
    "SlotProvider": "slots",
    "SQLITE": "sql",
    "SqlDialect": "sql",
    "SqlLeaseProvider": "sql",
    "CompositeProvider": "composite",
    "RedisProvider": "redis",
    "AsyncRedisProvider": "redis",
    "POSTGRES": "postgres",
    "PostgresProvider": "postgres",
    "AsyncPostgresProvider": "asyncpg",
    "MYSQL": "mysql",
    "MySQLProvider": "mysql",
    "ZooKeeperProvider": "zookeeper",
    "EtcdProvider": "etcd",
}

__all__ = [
    "MYSQL",
    "POSTGRES",
    "SQLITE",
    "AsyncPostgresProvider",
    "AsyncRedisProvider",
    "AsyncWorkerIdProvider",
    "CallableProvider",
    "CompositeProvider",
    "EnvProvider",
    "EtcdProvider",
    "HostnameHashProvider",
    "K8sOrdinalProvider",
    "Lease",
    "MySQLProvider",
    "PostgresProvider",
    "PrivateIPProvider",
    "RedisProvider",
    "SlotProvider",
    "SlotTarget",
    "SqlDialect",
    "SqlLeaseProvider",
    "StaticProvider",
    "WorkerIdProvider",
    "WorkerIds",
    "ZooKeeperProvider",
    "as_provider",
    "is_async_provider",
    "slot_capacity",
    "split_slot",
]


def __getattr__(name: str) -> object:
    module = _EXPORTS.get(name)
    if module is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(importlib.import_module(f".{module}", __name__), name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted([*globals(), *_EXPORTS])
