"""Tests for the SQLAlchemy column helpers."""

from __future__ import annotations

import pytest

pytest.importorskip("sqlalchemy")

from sqlalchemy import BigInteger, Column, create_engine, select
from sqlalchemy.orm import DeclarativeBase, Mapped, Session

from snowflakekit import (
    ConfigError,
    SnowflakeConfig,
    SnowflakeGenerator,
    reset_generators,
    set_default_generator,
)
from snowflakekit.core.info import parse_with
from snowflakekit.integrations.sqlalchemy import (
    snowflake_column,
    snowflake_mapped_column,
)


@pytest.fixture(autouse=True)
def _clean():
    reset_generators()
    yield
    reset_generators()


def _gen() -> SnowflakeGenerator:
    return SnowflakeGenerator(SnowflakeConfig(), worker_ids=1)


def test_mapped_column_inserts_increasing_ids() -> None:
    gen = _gen()

    class Base(DeclarativeBase):
        pass

    class Item(Base):
        __tablename__ = "items"
        id: Mapped[int] = snowflake_mapped_column(gen)

    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine)
    with Session(engine) as s:
        s.add_all([Item() for _ in range(20)])
        s.commit()
        ids = [i.id for i in s.scalars(select(Item).order_by(Item.id))]
    engine.dispose()
    assert len(set(ids)) == 20
    assert ids == sorted(ids)
    assert all(parse_with(gen.config, i).worker_id == 1 for i in ids)


def test_core_column_inserts_ids() -> None:
    from sqlalchemy import MetaData, Table, insert

    gen = _gen()
    t = Table("t", MetaData(), snowflake_column(gen, name="id"))
    engine = create_engine("sqlite://")
    t.metadata.create_all(engine)
    with engine.begin() as c:
        for _ in range(3):
            c.execute(insert(t))
        ids = [r[0] for r in c.execute(select(t.c.id).order_by(t.c.id))]
    engine.dispose()
    assert len(set(ids)) == 3 and ids == sorted(ids)


def test_column_shape() -> None:
    col = snowflake_column(_gen(), name="id")
    assert isinstance(col, Column)
    assert isinstance(col.type, BigInteger)
    assert col.primary_key


def test_kw_override() -> None:
    col = snowflake_column(_gen(), name="id", primary_key=False)
    assert not col.primary_key


def test_wide_layout_rejected() -> None:
    cfg = SnowflakeConfig(
        time_bits=41, node_bits=10, worker_bits=10, sequence_bits=4, signed=False
    )
    gen = SnowflakeGenerator(cfg, worker_ids=1)
    assert gen.config.total_bits > 63
    with pytest.raises(ConfigError, match="does not fit BIGINT"):
        snowflake_column(gen)
    with pytest.raises(ConfigError, match="Numeric"):
        snowflake_mapped_column(gen)


def _make_model(*args: object):
    class Base(DeclarativeBase):
        pass

    class Item(Base):
        __tablename__ = "items"
        id: Mapped[int] = snowflake_mapped_column(*args)  # type: ignore[arg-type]

    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine)
    return Item, engine


def _insert_ids(item, engine) -> list[int]:
    with Session(engine) as s:
        s.add_all([item() for _ in range(3)])
        s.commit()
        ids = list(s.scalars(select(item.id).order_by(item.id)))
    engine.dispose()
    return ids


def test_registered_after_declaration() -> None:
    item, engine = _make_model()  # declared first, no generator
    with SnowflakeGenerator(worker_ids=3) as gen:
        set_default_generator(gen)
        ids = _insert_ids(item, engine)
        assert {gen.parse(i).worker_id for i in ids} == {3}


def test_named_generator() -> None:
    item, engine = _make_model("orders")
    with SnowflakeGenerator(worker_ids=5) as gen:
        set_default_generator(gen, name="orders")
        ids = _insert_ids(item, engine)
        assert {gen.parse(i).worker_id for i in ids} == {5}


def test_core_column_registry_default() -> None:
    from sqlalchemy import MetaData, Table, insert

    t = Table("t", MetaData(), snowflake_column(name="id"))
    engine = create_engine("sqlite://")
    t.metadata.create_all(engine)
    with SnowflakeGenerator(worker_ids=4) as gen:
        set_default_generator(gen)
        with engine.begin() as c:
            c.execute(insert(t))
            (row,) = c.execute(select(t.c.id))
        assert gen.parse(row[0]).worker_id == 4
    engine.dispose()


def test_wide_layout_checked_on_resolve() -> None:
    item, engine = _make_model()
    cfg = SnowflakeConfig(
        time_bits=41, node_bits=10, worker_bits=10, sequence_bits=4, signed=False
    )
    with SnowflakeGenerator(cfg, worker_ids=1) as gen:
        set_default_generator(gen)
        with Session(engine) as s:
            s.add(item())
            with pytest.raises(Exception, match="does not fit BIGINT"):
                s.commit()
    engine.dispose()
