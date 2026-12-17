from __future__ import annotations

import warnings

import pytest

pytest.importorskip("tortoise")

from tortoise import Model, Tortoise, fields

from snowflakekit import InsecureWorkerIdWarning, SnowflakeConfig, SnowflakeGenerator
from snowflakekit.errors import ConfigError
from snowflakekit.integrations import tortoise as tmod
from snowflakekit.integrations.tortoise import SnowflakeField

GEN = SnowflakeGenerator(SnowflakeConfig(), worker_ids=(1, 2))


class PkItem(Model):
    id = SnowflakeField(primary_key=True, generator=GEN)
    name = fields.CharField(max_length=20, default="x")


class DefItem(Model):
    id = SnowflakeField(primary_key=True)


class PlainItem(Model):
    id = fields.IntField(primary_key=True)
    sid = SnowflakeField(generator=GEN)


@pytest.fixture(autouse=True)
async def db(monkeypatch):
    monkeypatch.setenv("SNOWFLAKEKIT_WORKER_ID", "0")
    tmod._reset_default_generator()
    await Tortoise.init(db_url="sqlite://:memory:", modules={"models": [__name__]})
    await Tortoise.generate_schemas()
    yield
    await Tortoise.close_connections()
    await Tortoise._reset_apps()
    tmod._reset_default_generator()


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


async def test_default_generator_honours_worker_env(monkeypatch):
    monkeypatch.setenv("SNOWFLAKEKIT_WORKER_ID", "7")
    item = await DefItem.create()
    assert tmod._get_default_generator().worker_id == 7
    assert tmod._get_default_generator() is tmod._get_default_generator()
    assert SnowflakeConfig().layout is not None
    assert item.id > 0


def test_layout_too_wide():
    wide = SnowflakeConfig(
        time_bits=42, node_bits=5, worker_bits=5, sequence_bits=12, signed=False
    )
    with pytest.raises(ConfigError, match="BIGINT"):
        SnowflakeField(generator=SnowflakeGenerator(wide, worker_ids=(0, 0)))


def test_async_provider_rejected():
    class AsyncProv:
        async def acquire(self, *a, **k): ...
        async def renew(self, *a, **k): ...
        async def release(self, *a, **k): ...

    with pytest.raises(TypeError):
        SnowflakeField(
            generator=SnowflakeGenerator(SnowflakeConfig(), worker_ids=AsyncProv())
        )


async def test_default_generator_warns_without_worker_id(monkeypatch):
    monkeypatch.delenv("SNOWFLAKEKIT_WORKER_ID")
    tmod._reset_default_generator()
    with pytest.warns(InsecureWorkerIdWarning, match="worker ID 0"):
        await DefItem.create()


async def test_default_generator_does_not_warn_with_worker_id():
    tmod._reset_default_generator()
    with warnings.catch_warnings():
        warnings.simplefilter("error", InsecureWorkerIdWarning)
        await DefItem.create()
