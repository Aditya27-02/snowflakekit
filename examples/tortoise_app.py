"""Tortoise ORM model with a Snowflake primary key (extra ``[tortoise]``)."""

from __future__ import annotations

import asyncio

from tortoise import Model, Tortoise, fields

from snowflakekit.integrations.tortoise import SnowflakeField


class Order(Model):
    """An order keyed by a Snowflake ID."""

    id = SnowflakeField(primary_key=True)
    name = fields.CharField(max_length=50)


async def main() -> None:
    """Create one order in an in-memory database."""
    await Tortoise.init(db_url="sqlite://:memory:", modules={"models": ["__main__"]})
    await Tortoise.generate_schemas()
    try:
        order = await Order.create(name="first")
        print(order.id)
    finally:
        await Tortoise.close_connections()


if __name__ == "__main__":
    asyncio.run(main())
