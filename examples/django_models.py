"""Django model with a Snowflake primary key (needs ``snowflakekit[django]``)."""

from django.db import models

from snowflakekit.integrations.django import SnowflakeField


class Order(models.Model):  # type: ignore[misc]  # django ships no stubs
    """An order whose primary key is a Snowflake ID filled on insert."""

    id = SnowflakeField(primary_key=True)
    total = models.IntegerField(default=0)

    class Meta:
        """Model options."""

        app_label = "shop"
