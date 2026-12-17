"""SQLAlchemy 2.0 model with Snowflake primary keys (in-memory SQLite)."""

from __future__ import annotations

from sqlalchemy import create_engine, select
from sqlalchemy.orm import DeclarativeBase, Mapped, Session

from snowflakekit import SnowflakeConfig, SnowflakeGenerator
from snowflakekit.integrations.sqlalchemy import snowflake_mapped_column

gen = SnowflakeGenerator(SnowflakeConfig(), worker_ids=1)


class Base(DeclarativeBase):
    """Declarative base."""


class Order(Base):
    """An order keyed by a Snowflake ID."""

    __tablename__ = "orders"

    id: Mapped[int] = snowflake_mapped_column(gen)


if __name__ == "__main__":
    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        session.add_all([Order(), Order()])
        session.commit()
        print([o.id for o in session.scalars(select(Order))])
