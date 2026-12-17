"""End to end: two app servers, one lease table, Snowflake primary keys.

Story:
1. Two servers start. Each asks the shared lease table for a free worker ID
   (here SQLite; in production PostgresProvider / RedisProvider / ...).
2. Each server stamps new orders with IDs from its own generator. The IDs never
   collide, because no two live servers hold the same worker ID.
3. SQLAlchemy uses the ID as the primary key; pydantic sends it to the browser
   as a string (JavaScript numbers lose precision above 2**53).
4. Any ID can be decoded later: which server made it, and when.

Run: uv run python examples/example.py
"""

from __future__ import annotations

import os
import sqlite3
import tempfile

from pydantic import BaseModel
from sqlalchemy import BigInteger, String, create_engine, select
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column

from snowflakekit import SnowflakeConfig, SnowflakeGenerator, parse
from snowflakekit.integrations.pydantic import SnowflakeIDStr
from snowflakekit.providers.sql import SQLITE, SqlLeaseProvider

config = SnowflakeConfig()  # default layout: 41 time / 5 node / 5 worker / 12 sequence


class Base(DeclarativeBase):
    """Declarative base."""


class Order(Base):
    """An order keyed by a Snowflake ID."""

    __tablename__ = "orders"

    # A real server has one generator per process and writes
    # ``id: Mapped[int] = snowflake_mapped_column(gen)``
    # (snowflakekit.integrations.sqlalchemy). Two servers live in this one
    # script, so the ID is passed in by hand.
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    item: Mapped[str] = mapped_column(String(50))


class OrderOut(BaseModel):
    """API response: the ID goes out as a string."""

    id: SnowflakeIDStr
    item: str


def lease_provider(path: str) -> SqlLeaseProvider:
    """One lease row per live server; production: PostgresProvider(dsn, ttl_s=30)."""
    return SqlLeaseProvider(
        lambda: sqlite3.connect(path), dialect=SQLITE, ttl_s=30, target="worker"
    )


def main() -> None:
    """Run the two-server story."""
    with tempfile.TemporaryDirectory() as tmp:
        leases = os.path.join(tmp, "leases.db")
        engine = create_engine(f"sqlite:///{os.path.join(tmp, 'app.db')}")
        Base.metadata.create_all(engine)

        # 1. Two servers start and lease different worker IDs.
        with (
            SnowflakeGenerator(config, worker_ids=lease_provider(leases)) as server_a,
            SnowflakeGenerator(config, worker_ids=lease_provider(leases)) as server_b,
        ):
            print(f"server A worker_id={server_a.worker_id}")
            print(f"server B worker_id={server_b.worker_id}")

            # 2. Both write orders at the same time; IDs never collide.
            with Session(engine) as session:
                for n in range(3):
                    session.add(Order(id=server_a.next_id(), item=f"A-{n}"))
                    session.add(Order(id=server_b.next_id(), item=f"B-{n}"))
                session.commit()

                # 3. Read back sorted by ID = sorted by creation time.
                orders = session.scalars(select(Order).order_by(Order.id)).all()
                for order in orders:
                    out = OrderOut.model_validate(order, from_attributes=True)
                    # 4. Decode: who made it and when.
                    info = parse(order.id, config=config)
                    when = f"{info.datetime:%H:%M:%S.%f}"
                    print(
                        f"{out.model_dump_json()}  "
                        f"worker={info.worker_id} seq={info.sequence} at={when}"
                    )


if __name__ == "__main__":
    main()
