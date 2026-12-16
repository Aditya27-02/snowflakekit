"""Tests for the SQLAlchemy column helpers."""

from __future__ import annotations

import pytest

pytest.importorskip("sqlalchemy")

from sqlalchemy import BigInteger, Column, create_engine, select
from sqlalchemy.orm import DeclarativeBase, Mapped, Session

from snowflakekit import ConfigError, SnowflakeConfig, SnowflakeGenerator
from snowflakekit.core.info import parse_with
from snowflakekit.integrations.sqlalchemy import (
    snowflake_column,
    snowflake_mapped_column,
)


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
