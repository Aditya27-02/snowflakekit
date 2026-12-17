from __future__ import annotations

import itertools
import os
import warnings

import pytest

pytest.importorskip("django")

import django
from django.conf import settings

if not settings.configured:
    settings.configure(
        DATABASES={
            "default": {"ENGINE": "django.db.backends.sqlite3", "NAME": ":memory:"}
        },
        INSTALLED_APPS=[],
        DEFAULT_AUTO_FIELD="django.db.models.BigAutoField",
        USE_TZ=True,
    )
    django.setup()

from django.db import connection, models

from snowflakekit import (
    ConfigError,
    InsecureWorkerIdWarning,
    SnowflakeConfig,
    SnowflakeGenerator,
)
from snowflakekit.integrations import django as sfk_django
from snowflakekit.integrations.django import SnowflakeField
from snowflakekit.testing import FakeClock


class Order(models.Model):
    id = SnowflakeField(primary_key=True)

    class Meta:
        app_label = "sfk_test"


class Item(models.Model):
    pk_id = models.AutoField(primary_key=True)
    sid = SnowflakeField(unique=True)

    class Meta:
        app_label = "sfk_test"


@pytest.fixture(autouse=True)
def _tables(monkeypatch):
    # The default generator reads SNOWFLAKEKIT_* at first insert; keep the
    # caller's environment out of it.
    for name in [n for n in os.environ if n.startswith("SNOWFLAKEKIT_")]:
        monkeypatch.delenv(name)
    # An explicit ID: the default generator would warn without one.
    monkeypatch.setenv("SNOWFLAKEKIT_WORKER_ID", "0")
    sfk_django._reset_default_generator()
    with connection.schema_editor() as editor:
        editor.create_model(Order)
        editor.create_model(Item)
    yield
    with connection.schema_editor() as editor:
        editor.delete_model(Item)
        editor.delete_model(Order)
    sfk_django._reset_default_generator()


def test_save_create_bulk_fill_increasing_ids(monkeypatch):
    # Pin the shared generator to a fake clock: on the wall clock a backwards
    # step past max_backwards_ms raises instead of issuing, which made this
    # test depend on the host clock.
    cfg = SnowflakeConfig(worker_id=0)
    monkeypatch.setattr(
        sfk_django, "_default_generator", SnowflakeGenerator(cfg, clock=FakeClock())
    )
    a = Order()
    a.save()
    b = Order.objects.create()
    c, d = Order.objects.bulk_create([Order(), Order()])
    ids = [a.id, b.id, c.id, d.id]
    assert all(isinstance(i, int) for i in ids)
    assert all(x < y for x, y in itertools.pairwise(ids))  # strictly increasing
    for i in ids:
        info = SnowflakeGenerator(cfg, worker_ids=0).parse(i)
        assert (info.node_id, info.worker_id) == (0, 0)
    assert Order.objects.count() == 4


def test_explicit_id_kept():
    Order.objects.create(id=12345)
    assert Order.objects.get().id == 12345
    o = Order(id=99)
    o.save()
    assert o.id == 99


def test_existing_id_not_regenerated_on_resave():
    o = Order.objects.create()
    first = o.id
    o.save()
    assert o.id == first
    assert Order.objects.count() == 1


def test_non_pk_field_filled():
    i = Item.objects.create()
    assert i.sid is not None
    assert Item.objects.get(pk=i.pk).sid == i.sid


def test_default_generator_honours_worker_id(monkeypatch):
    monkeypatch.setenv("SNOWFLAKEKIT_WORKER_ID", "7")
    o = Order.objects.create()
    assert SnowflakeGenerator(SnowflakeConfig(worker_id=7)).parse(o.id).worker_id == 7


def test_explicit_generator_used():
    gen = SnowflakeGenerator(SnowflakeConfig(worker_id=3))

    class Own(models.Model):
        id = SnowflakeField(primary_key=True, generator=gen)

        class Meta:
            app_label = "sfk_test"

    with connection.schema_editor() as editor:
        editor.create_model(Own)
    try:
        o = Own.objects.create()
        assert gen.parse(o.id).worker_id == 3
    finally:
        with connection.schema_editor() as editor:
            editor.delete_model(Own)


def test_deconstruct_drops_generator():
    gen = SnowflakeGenerator(worker_ids=0)
    f = SnowflakeField(primary_key=True, generator=gen)
    _, path, args, kwargs = f.deconstruct()
    assert "generator" not in kwargs
    assert kwargs["primary_key"] is True
    assert path.endswith("SnowflakeField")
    clone = SnowflakeField(*args, **kwargs)
    assert clone.primary_key


def test_wide_layout_rejected():
    cfg = SnowflakeConfig(
        time_bits=42, node_bits=5, worker_bits=5, sequence_bits=12, signed=False
    )
    assert cfg.total_bits == 64
    with pytest.raises(ConfigError, match="BIGINT"):
        SnowflakeField(generator=SnowflakeGenerator(cfg, worker_ids=0))


def test_async_provider_rejected():
    class AsyncProv:
        async def acquire(self, config): ...

        async def renew(self, lease, last_timestamp_ms): ...

        async def release(self, lease, last_timestamp_ms): ...

    gen = SnowflakeGenerator(worker_ids=AsyncProv())
    with pytest.raises(TypeError):
        SnowflakeField(generator=gen)


def test_default_generator_warns_without_worker_id(monkeypatch):
    monkeypatch.delenv("SNOWFLAKEKIT_WORKER_ID")
    sfk_django._reset_default_generator()
    with pytest.warns(InsecureWorkerIdWarning, match="worker ID 0"):
        Order.objects.create()


def test_default_generator_does_not_warn_with_worker_id():
    sfk_django._reset_default_generator()
    with warnings.catch_warnings():
        warnings.simplefilter("error", InsecureWorkerIdWarning)
        Order.objects.create()
