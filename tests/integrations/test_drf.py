from __future__ import annotations

import json

import pytest

pytest.importorskip("rest_framework")

from django.conf import settings

if not settings.configured:
    settings.configure(USE_I18N=False)

from rest_framework import serializers

from snowflakekit import SnowflakeConfig
from snowflakekit.integrations.drf import SnowflakeIDField


class OrderSerializer(serializers.Serializer):
    id = SnowflakeIDField()


def test_json_round_trip_preserves_low_bits():
    value = 2**53 + 1
    payload = json.loads(json.dumps(OrderSerializer({"id": value}).data))
    assert payload == {"id": "9007199254740993"}
    serializer = OrderSerializer(data=payload)
    assert serializer.is_valid(), serializer.errors
    assert serializer.validated_data == {"id": value}


@pytest.mark.parametrize("value", [0, "0", 42, "42", 2**63 - 1, str(2**63 - 1)])
def test_int_and_decimal_inputs(value):
    result = SnowflakeIDField().run_validation(value)
    assert type(result) is int
    assert result == int(value)


@pytest.mark.parametrize(
    "value",
    [True, False, -1, "-1", 1.0, 1.5, "", "+1", " 1", "1e2", "\uff11", [], {}, None],
)
def test_rejects_non_ids(value):
    with pytest.raises(serializers.ValidationError):
        SnowflakeIDField().run_validation(value)


@pytest.mark.parametrize("value", [2**63, str(2**63), "9" * 5000])
def test_overflow_is_a_field_error(value):
    serializer = OrderSerializer(data={"id": value})
    assert not serializer.is_valid()
    assert serializer.errors["id"][0].code == "overflow"


@pytest.mark.parametrize(
    "config",
    [
        SnowflakeConfig(worker_bits=3),
        SnowflakeConfig(time_bits=42, signed=False),
    ],
)
def test_custom_layout_bounds(config):
    field = SnowflakeIDField(config=config)
    limit = 1 << config.total_bits
    assert field.run_validation(str(limit - 1)) == limit - 1
    with pytest.raises(serializers.ValidationError):
        field.run_validation(str(limit))


def test_nullable_field():
    assert SnowflakeIDField(allow_null=True).run_validation(None) is None
