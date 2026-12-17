"""The default-worker-ID warning (review finding S1)."""

from __future__ import annotations

import copy
import dataclasses
import pickle
import warnings

import pytest

from snowflakekit import (
    InsecureWorkerIdWarning,
    SnowflakeConfig,
    SnowflakeGenerator,
    presets,
)


def _warns(build):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        gen = build()
    gen.close()
    return [w for w in caught if issubclass(w.category, InsecureWorkerIdWarning)]


def _assert_warns_here(build):
    found = _warns(build)
    assert len(found) == 1
    assert found[0].filename == __file__  # points at the caller
    assert "worker ID 0" in str(found[0].message)
    assert "worker_ids=" in str(found[0].message)
    assert "SNOWFLAKEKIT_WORKER_ID" in str(found[0].message)
    assert "docs/worker-ids.md" in str(found[0].message)


def test_default_generator_warns():
    _assert_warns_here(lambda: SnowflakeGenerator())


def test_default_config_warns():
    _assert_warns_here(lambda: SnowflakeGenerator(SnowflakeConfig()))


def test_other_defaulted_config_still_warns():
    _assert_warns_here(lambda: SnowflakeGenerator(SnowflakeConfig(clock="monotonic")))


@pytest.mark.parametrize(
    "build",
    [
        lambda: SnowflakeGenerator(worker_ids=0),
        lambda: SnowflakeGenerator(worker_ids=(0, 0)),
        lambda: SnowflakeGenerator(SnowflakeConfig(worker_id=0)),
        lambda: SnowflakeGenerator(SnowflakeConfig(node_id=0)),
        lambda: SnowflakeGenerator(SnowflakeConfig(worker_id=3)),
        lambda: SnowflakeGenerator(SnowflakeConfig.twitter(worker_id=0)),
        lambda: SnowflakeGenerator(presets.discord(node_id=1)),
        lambda: SnowflakeGenerator(SnowflakeConfig.bits32(epoch_ms=1, worker_id=2)),
        lambda: SnowflakeGenerator(
            SnowflakeConfig.from_env(environ={"SNOWFLAKEKIT_WORKER_ID": "0"})
        ),
        lambda: SnowflakeGenerator(
            SnowflakeConfig.from_env(environ={"SNOWFLAKEKIT_NODE_ID": "0"})
        ),
        lambda: SnowflakeGenerator(SnowflakeConfig.from_env(environ={}, worker_id=0)),
        lambda: SnowflakeGenerator(SnowflakeConfig.from_mapping({"worker_id": 0})),
    ],
)
def test_explicit_ids_do_not_warn(build):
    assert _warns(build) == []


def test_presets_without_ids_warn():
    _assert_warns_here(lambda: SnowflakeGenerator(presets.twitter()))
    _assert_warns_here(lambda: SnowflakeGenerator(SnowflakeConfig.js_safe()))


def test_settings_set_by_env_do_not_warn(monkeypatch):
    pytest.importorskip("pydantic_settings")
    from snowflakekit.settings import SnowflakeSettings

    monkeypatch.setenv("SNOWFLAKEKIT_WORKER_ID", "4")
    assert _warns(lambda: SnowflakeSettings().build_generator()) == []
    monkeypatch.delenv("SNOWFLAKEKIT_WORKER_ID")
    assert len(_warns(lambda: SnowflakeSettings().build_generator())) == 1


def test_default_marker_keeps_equality_hash_repr_and_survives_copies():
    default = SnowflakeConfig()
    explicit = SnowflakeConfig(node_id=0, worker_id=0)
    assert default == explicit
    assert hash(default) == hash(explicit)
    assert repr(default) == repr(explicit)
    assert default.node_id == 0
    assert default.ids_defaulted
    assert not explicit.ids_defaulted
    for clone in (
        copy.copy(default),
        copy.deepcopy(default),
        pickle.loads(pickle.dumps(default)),
        dataclasses.replace(default, clock="monotonic"),
    ):
        assert clone.ids_defaulted
    assert not dataclasses.replace(default, worker_id=0).ids_defaulted
    assert not pickle.loads(pickle.dumps(explicit)).ids_defaulted
