"""Tests for the command-line interface."""

from __future__ import annotations

import json
import subprocess
import sys

import pytest

from snowflakekit import SnowflakeConfig, presets
from snowflakekit.cli import main


def _run(capsys: pytest.CaptureFixture[str], *argv: str) -> tuple[int, str, str]:
    code = main(list(argv))
    out = capsys.readouterr()
    return code, out.out, out.err


def test_generate_and_inspect_round_trip(capsys: pytest.CaptureFixture[str]) -> None:
    code, out, _ = _run(
        capsys, "generate", "-n", "3", "--preset", "twitter", "--worker-id", "4"
    )
    assert code == 0
    ids = out.split()
    assert len(ids) == 3
    assert ids == sorted(ids, key=int)
    code, out, _ = _run(capsys, "inspect", ids[0], "--preset", "twitter", "--json")
    assert code == 0
    info = json.loads(out)[0]
    assert info["id"] == ids[0]
    assert info["worker_id"] == 4


def test_inspect_with_bits(capsys: pytest.CaptureFixture[str]) -> None:
    cfg = SnowflakeConfig()
    value = cfg.compose(timestamp_ms=cfg.epoch_ms + 5, worker_id=3, sequence=7)
    code, out, _ = _run(
        capsys,
        "inspect",
        str(value),
        "--epoch-ms",
        str(cfg.epoch_ms),
        "--time-bits",
        "41",
    )
    assert code == 0
    assert "worker_id: 3" in out
    assert "sequence: 7" in out


def test_inspect_without_layout_is_usage_error(
    capsys: pytest.CaptureFixture[str],
) -> None:
    code, _, err = _run(capsys, "inspect", "123")
    assert code == 2
    assert "cannot detect layout" in err
    assert "--preset default" in err
    assert "--from-env" in err


def test_inspect_preset_default(capsys: pytest.CaptureFixture[str]) -> None:
    cfg = SnowflakeConfig()
    value = cfg.compose(timestamp_ms=cfg.epoch_ms + 9, node_id=2, sequence=4)
    code, out, _ = _run(capsys, "inspect", str(value), "--preset", "default")
    assert code == 0
    assert "node_id: 2" in out
    assert "sequence: 4" in out


def test_inspect_from_env(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg = presets.discord()
    value = cfg.compose(timestamp_ms=cfg.epoch_ms + 9, worker_id=5)
    monkeypatch.setenv("SNOWFLAKEKIT_PRESET", "discord")
    code, out, _ = _run(capsys, "inspect", str(value), "--from-env")
    assert code == 0
    assert "worker_id: 5" in out
    monkeypatch.setenv("APP_SF_PRESET", "discord")
    code, out, _ = _run(capsys, "inspect", str(value), "--from-env", "APP_SF_")
    assert code == 0
    assert "worker_id: 5" in out
    code, _, err = _run(
        capsys, "inspect", str(value), "--from-env", "--preset", "twitter"
    )
    assert code == 2
    assert "--from-env" in err


def test_inspect_codec(capsys: pytest.CaptureFixture[str]) -> None:
    text = "0My4EYZEdtI"
    code, out, _ = _run(
        capsys, "inspect", text, "--preset", "twitter", "--codec", "base62", "--json"
    )
    assert code == 0
    assert json.loads(out)[0]["id"] == "310931223683792896"


def test_encode_auto_width_bits(capsys: pytest.CaptureFixture[str]) -> None:
    value = str(1 << 90)
    code, _, _ = _run(capsys, "encode", value, "--codec", "base62", "--width", "auto")
    assert code == 1
    code, out, _ = _run(
        capsys,
        "encode",
        value,
        "--codec",
        "base62",
        "--width",
        "auto",
        "--bits",
        "96",
    )
    assert code == 0
    assert len(out.strip()) == 17
    code, out, _ = _run(capsys, "decode", out.strip(), "--codec", "base62")
    assert out.strip() == value


def test_inspect_bad_id_is_value_error(capsys: pytest.CaptureFixture[str]) -> None:
    code, _, err = _run(capsys, "inspect", "abc", "--preset", "twitter")
    assert code == 1
    assert err


def test_generate_encoding_json(capsys: pytest.CaptureFixture[str]) -> None:
    code, out, _ = _run(capsys, "generate", "-n", "2", "--encoding", "base62", "--json")
    assert code == 0
    rows = json.loads(out)
    assert len(rows) == 2
    assert all(len(r["encoded"]) == 11 for r in rows)


def test_generate_preset_needing_epoch(capsys: pytest.CaptureFixture[str]) -> None:
    code, _, err = _run(capsys, "generate", "--preset", "bits32")
    assert code == 2
    assert "--epoch-ms" in err
    cfg = presets.instagram(epoch_ms=1_700_000_000_000)
    assert cfg.epoch_ms == 1_700_000_000_000
    code, out, _ = _run(
        capsys, "generate", "--preset", "instagram", "--epoch-ms", "1700000000000"
    )
    assert code == 0
    assert out.strip().isdigit()


def test_generate_out_of_range_worker_is_value_error(
    capsys: pytest.CaptureFixture[str],
) -> None:
    code, _, err = _run(capsys, "generate", "--worker-id", "99999")
    assert code == 1
    assert err


def test_generate_n_zero(capsys: pytest.CaptureFixture[str]) -> None:
    assert _run(capsys, "generate", "-n", "0")[0] == 2


def test_encode_decode(capsys: pytest.CaptureFixture[str]) -> None:
    code, out, _ = _run(capsys, "encode", "12345", "--codec", "base62")
    assert code == 0
    text = out.strip()
    code, out, _ = _run(capsys, "decode", text, "--codec", "base62")
    assert (code, out.strip()) == (0, "12345")
    code, out, _ = _run(capsys, "encode", "1", "--codec", "hex", "--width", "auto")
    assert out.strip() == "0000000000000001"
    code, out, _ = _run(capsys, "encode", "1", "--codec", "hex", "--width", "4")
    assert out.strip() == "0001"


def test_encode_errors(capsys: pytest.CaptureFixture[str]) -> None:
    assert _run(capsys, "encode", "-1", "--codec", "hex")[0] == 1
    assert _run(capsys, "encode", "1", "--codec", "hex", "--width", "x")[0] == 2
    assert _run(capsys, "decode", "!!", "--codec", "base62")[0] == 1


def test_layout(capsys: pytest.CaptureFixture[str]) -> None:
    code, out, _ = _run(capsys, "layout", "--preset", "twitter")
    assert code == 0
    assert out.strip()
    code, out, _ = _run(capsys, "layout", "--preset", "discord", "--json")
    assert code == 0
    data = json.loads(out)
    assert data["total_bits"] == 64
    assert data["segments"][0]["kind"] == "time"


def test_layout_bits_and_unknown_preset(capsys: pytest.CaptureFixture[str]) -> None:
    code, out, _ = _run(
        capsys, "layout", "--time-bits", "39", "--sequence-bits", "13", "--json"
    )
    assert code == 0
    assert json.loads(out)["total_bits"] == 39 + 5 + 5 + 13
    code, _, err = _run(capsys, "layout", "--preset", "nope")
    assert code == 1
    assert "nope" in err


def test_usage_errors(capsys: pytest.CaptureFixture[str]) -> None:
    assert _run(capsys, "bogus")[0] == 2
    assert _run(capsys)[0] == 2
    assert _run(capsys, "--help")[0] == 0


def test_module_entry_point() -> None:
    result = subprocess.run(
        [sys.executable, "-m", "snowflakekit", "encode", "255", "--codec", "hex"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0
    assert result.stdout.strip() == "ff"
