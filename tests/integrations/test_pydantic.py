from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest

pydantic = pytest.importorskip("pydantic")

from pydantic import BaseModel, ValidationError  # noqa: E402

from snowflakekit.integrations.pydantic import SnowflakeIDStr  # noqa: E402


class M(BaseModel):
    id: SnowflakeIDStr


BIG = 2**62 + 12345


def test_accepts_int_and_str() -> None:
    assert M(id=BIG).id == BIG
    assert M(id=str(BIG)).id == BIG
    assert M.model_validate_json(f'{{"id": "{BIG}"}}').id == BIG
    assert M.model_validate_json(f'{{"id": {BIG}}}').id == BIG
    assert M(id=0).id == 0


BAD = [
    True,
    False,
    1.5,
    1.0,
    -1,
    "-1",
    "12a",
    "",
    " 1",
    "1.0",
    "\u0661\u0662",
    None,
    b"1",
]


@pytest.mark.parametrize("bad", BAD)
def test_rejects(bad: object) -> None:
    with pytest.raises(ValidationError):
        M(id=bad)  # type: ignore[arg-type]


def test_serialisation() -> None:
    m = M(id=BIG)
    assert m.model_dump() == {"id": BIG}
    assert isinstance(m.model_dump()["id"], int)
    assert m.model_dump(mode="json") == {"id": str(BIG)}
    assert json.loads(m.model_dump_json()) == {"id": str(BIG)}


def test_json_schema() -> None:
    for mode in ("validation", "serialization"):
        prop = M.model_json_schema(mode=mode)["properties"]["id"]
        assert prop["type"] == "string"
        assert prop["pattern"] == "^[0-9]+$"
        assert prop["maxLength"] == 20


def test_fastapi_example() -> None:
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    path = Path(__file__).parents[2] / "examples" / "fastapi_app.py"
    spec = importlib.util.spec_from_file_location("fastapi_app_example", path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    app = module.app

    with TestClient(app) as client:
        a = client.post("/items").json()["id"]
        b = client.post("/items").json()["id"]
    assert isinstance(a, str)
    assert a.isdigit()
    assert int(b) > int(a)


def test_rejects_oversized_values() -> None:
    top = 2**64 - 1
    assert M(id=top).id == top
    assert M(id=str(top)).id == top
    for bad in (top + 1, str(top + 1), "9" * 5000, "0" * 21, 10**5000):
        with pytest.raises(ValidationError):
            M(id=bad)
    with pytest.raises(ValidationError):
        M.model_validate_json('{"id": "' + "1" * 100_000 + '"}')
