"""Tests for snowflakekit.settings (extra [settings])."""

from __future__ import annotations

import builtins
import importlib
import sys
from pathlib import Path

import pytest

pytest.importorskip("pydantic_settings")

from pydantic import BaseModel, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from snowflakekit.errors import MissingExtraError
from snowflakekit.settings import SnowflakeOptions, SnowflakeSettings


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    import os

    for key in list(os.environ):
        if key.upper().startswith("SNOWFLAKEKIT_"):
            monkeypatch.delenv(key)


def test_env_vars(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SNOWFLAKEKIT_PRESET", "discord")
    monkeypatch.setenv("SNOWFLAKEKIT_WORKER_ID", "7")
    monkeypatch.setenv("SNOWFLAKEKIT_SOMETHING_ELSE", "x")
    s = SnowflakeSettings(_env_file=None)  # type: ignore[call-arg]
    cfg = s.to_config()
    assert cfg.worker_id == 7
    assert cfg.time_bits == 42


def test_init_kwargs_and_defaults() -> None:
    s = SnowflakeSettings(_env_file=None, worker_id=3)  # type: ignore[call-arg]
    assert s.to_config().worker_id == 3
    assert SnowflakeOptions().to_config().time_bits == 41


def test_frozen_and_options_forbid_extra() -> None:
    s = SnowflakeOptions(worker_id=1)
    with pytest.raises(ValidationError):
        s.worker_id = 2  # type: ignore[misc]
    with pytest.raises(ValidationError):
        SnowflakeOptions(bogus=1)  # type: ignore[call-arg]


def test_dotenv_file(tmp_path: Path) -> None:
    env = tmp_path / "test.env"
    env.write_text("SNOWFLAKEKIT_NODE_ID=2\nSNOWFLAKEKIT_WORKER_ID=5\n")
    s = SnowflakeSettings(_env_file=str(env))  # type: ignore[call-arg]
    cfg = s.to_config()
    assert (cfg.node_id, cfg.worker_id) == (2, 5)


def test_nested_in_user_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    class AppSettings(BaseSettings):
        model_config = SettingsConfigDict(env_prefix="APP_", env_nested_delimiter="__")
        snowflake: SnowflakeOptions = SnowflakeOptions()

    monkeypatch.setenv("APP_SNOWFLAKE__WORKER_ID", "3")
    app = AppSettings(_env_file=None)  # type: ignore[call-arg]
    assert app.snowflake.to_config().worker_id == 3


def test_embeds_in_plain_model() -> None:
    class Holder(BaseModel):
        sf: SnowflakeOptions

    h = Holder.model_validate({"sf": {"preset": "twitter", "worker_id": 1}})
    assert h.sf.to_config().worker_id == 1


def test_invalid_combination_names_field() -> None:
    with pytest.raises(ValidationError) as info:
        SnowflakeOptions(worker_id=999)
    assert "worker_id" in str(info.value)
    with pytest.raises(ValidationError) as info:
        SnowflakeSettings(_env_file=None, time_bits=10, node_bits=40)  # type: ignore[call-arg]
    assert "bits" in str(info.value)


def test_invalid_env_value(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SNOWFLAKEKIT_WORKER_ID", "abc")
    with pytest.raises(ValidationError, match="worker_id"):
        SnowflakeSettings(_env_file=None)  # type: ignore[call-arg]


def test_strategy_static() -> None:
    gen = SnowflakeOptions(worker_id=4).build_generator()
    with gen:
        assert gen.worker_id == 4
        assert gen.next_id() != gen.next_id()


def test_strategy_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SNOWFLAKEKIT_WORKER_ID", "6")
    gen = SnowflakeOptions(worker_id_strategy="env").build_generator()
    with gen:
        assert gen.worker_id == 6
        gen.next_id()


def test_strategy_k8s(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("POD_INDEX", "9")
    gen = SnowflakeOptions(worker_id_strategy="k8s").build_generator()
    with gen:
        assert gen.worker_id == 9
        gen.next_id()


def test_strategy_ip() -> None:
    gen = SnowflakeOptions(worker_id_strategy="ip").build_generator()
    with gen:
        assert gen.next_id() > 0


@pytest.mark.filterwarnings("ignore::snowflakekit.errors.InsecureWorkerIdWarning")
def test_strategy_hostname() -> None:
    gen = SnowflakeOptions(worker_id_strategy="hostname").build_generator()
    with gen:
        assert gen.next_id() > 0


@pytest.mark.skipif(sys.platform == "win32", reason="needs fcntl")
def test_strategy_slot(tmp_path: Path) -> None:
    opts = SnowflakeOptions(worker_id_strategy="slot", slot_dir=str(tmp_path))
    with opts.build_generator() as gen:
        assert gen.next_id() > 0
    assert list(tmp_path.glob("*.lock"))


def test_invalid_strategy() -> None:
    with pytest.raises(ValidationError):
        SnowflakeOptions(worker_id_strategy="nope")  # type: ignore[arg-type]


def test_missing_extra_hint(monkeypatch: pytest.MonkeyPatch) -> None:
    real_import = builtins.__import__

    def fake_import(name: str, *args: object, **kwargs: object) -> object:
        if name.split(".")[0] in {"pydantic", "pydantic_settings"}:
            raise ImportError(f"hidden {name}")
        return real_import(name, *args, **kwargs)  # type: ignore[arg-type]

    for mod in [
        m for m in sys.modules if m.split(".")[0] in {"pydantic", "pydantic_settings"}
    ]:
        monkeypatch.delitem(sys.modules, mod)
    monkeypatch.delitem(sys.modules, "snowflakekit.settings")
    monkeypatch.setattr(builtins, "__import__", fake_import)
    with pytest.raises(
        MissingExtraError, match=r"pip install 'snowflakekit\[settings\]'"
    ):
        importlib.import_module("snowflakekit.settings")


def test_core_import_loads_no_pydantic() -> None:
    import subprocess

    code = (
        "import sys, snowflakekit; "
        "sys.exit(any(m.split('.')[0]=='pydantic' for m in sys.modules))"
    )
    assert subprocess.run([sys.executable, "-c", code], check=False).returncode == 0
