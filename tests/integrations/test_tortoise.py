from __future__ import annotations

import warnings

import pytest

pytest.importorskip("tortoise")

from tortoise import Model, Tortoise, fields

from snowflakekit import (
    InsecureWorkerIdWarning,
    SnowflakeConfig,
    SnowflakeGenerator,
    reset_generators,
    set_default_generator,
)
from snowflakekit.errors import ConfigError
from snowflakekit.integrations.tortoise import SnowflakeField

GEN = SnowflakeGenerator(SnowflakeConfig(), worker_ids=(1, 2))


class PkItem(Model):
    id = SnowflakeField(primary_key=True, generator=GEN)
    name = fields.CharField(max_length=20, default="x")


class DefItem(Model):
    id = SnowflakeField(primary_key=True)


class NamedItem(Model):
    id = SnowflakeField(primary_key=True, generator="orders")


class PlainItem(Model):
    id = fields.IntField(primary_key=True)
    sid = SnowflakeField(generator=GEN)


@pytest.fixture(autouse=True)
async def db(monkeypatch):
    monkeypatch.setenv("SNOWFLAKEKIT_WORKER_ID", "0")
    reset_generators()
    await Tortoise.init(db_url="sqlite://:memory:", modules={"models": [__name__]})
    await Tortoise.generate_schemas()
    yield
    await Tortoise.close_connections()
    await Tortoise._reset_apps()
    reset_generators()


def _parse(i: int):
    return GEN.parse(i)


async def test_create_and_save_fill_increasing_ids():
    a = await PkItem.create(name="a")
    b = PkItem(name="b")
    await b.save()
    assert a.id < b.id
    assert _parse(a.id).worker_id == 2
    assert _parse(b.id).node_id == 1
    assert await PkItem.get(id=a.id) is not None


async def test_bulk_create():
    objs = [PkItem(name=str(i)) for i in range(5)]
    await PkItem.bulk_create(objs)
    ids = [o.id for o in objs]
    assert ids == sorted(set(ids))
    assert await PkItem.all().count() == 5
    assert sorted(await PkItem.all().values_list("id", flat=True)) == ids


async def test_explicit_id_kept():
    item = await PkItem.create(id=12345, name="e")
    assert item.id == 12345
    assert (await PkItem.get(id=12345)).id == 12345
    item.name = "again"
    await item.save()
    assert item.id == 12345
    assert await PkItem.all().count() == 1


async def test_non_pk_field_filled():
    p = await PlainItem.create()
    assert p.sid > 0
    assert _parse(p.sid).worker_id == 2


def test_pk_not_generated():
    assert PkItem._meta.fields_map["id"].generated is False
    assert DefItem._meta.fields_map["id"].generated is False


async def test_registered_after_declaration():
    # DefItem was declared at import with no generator.
    with SnowflakeGenerator(worker_ids=3) as gen:
        set_default_generator(gen)
        item = await DefItem.create()
        assert gen.parse(item.id).worker_id == 3


async def test_named_generator():
    with SnowflakeGenerator(worker_ids=5) as gen:
        set_default_generator(gen, name="orders")
        item = await NamedItem.create()
        assert gen.parse(item.id).worker_id == 5


async def test_explicit_generator_ignores_registry():
    with SnowflakeGenerator(worker_ids=6) as other:
        set_default_generator(other)
        item = await PkItem.create()
    assert _parse(item.id).worker_id == 2


async def test_async_provider_generator_accepted():
    class AsyncProv:
        async def acquire(self, *a, **k): ...
        async def renew(self, *a, **k): ...
        async def release(self, *a, **k): ...

    gen = SnowflakeGenerator(SnowflakeConfig(), worker_ids=AsyncProv())
    assert SnowflakeField(generator=gen) is not None


async def test_wide_layout_checked_on_resolve():
    wide = SnowflakeConfig(
        time_bits=42, node_bits=5, worker_bits=5, sequence_bits=12, signed=False
    )
    with SnowflakeGenerator(wide, worker_ids=(0, 0)) as gen:
        set_default_generator(gen)
        with pytest.raises(ConfigError, match="BIGINT"):
            await DefItem.create()


def test_layout_too_wide():
    wide = SnowflakeConfig(
        time_bits=42, node_bits=5, worker_bits=5, sequence_bits=12, signed=False
    )
    with pytest.raises(ConfigError, match="BIGINT"):
        SnowflakeField(generator=SnowflakeGenerator(wide, worker_ids=(0, 0)))


async def test_default_generator_warns_without_worker_id(monkeypatch):
    monkeypatch.delenv("SNOWFLAKEKIT_WORKER_ID")
    with pytest.warns(InsecureWorkerIdWarning, match="worker ID 0"):
        await DefItem.create()


async def test_default_generator_does_not_warn_with_worker_id():
    with warnings.catch_warnings():
        warnings.simplefilter("error", InsecureWorkerIdWarning)
        await DefItem.create()
