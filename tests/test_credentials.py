"""Credential support for a secured Scylla (auth + TLS) and a Redis ACL user. No stack needed."""

from __future__ import annotations

import ssl
from types import SimpleNamespace
from typing import Any

import pytest

from fingerprinter import coord as coord_mod
from fingerprinter import db as db_mod
from fingerprinter.config import RedisConfig, ScyllaConfig, Settings


def test_settings_read_credentials_from_the_environment_and_hide_the_passwords() -> None:
    s = Settings.from_env(
        {
            "FINGERPRINTER_SCYLLA__USERNAME": "fp_app",
            "FINGERPRINTER_SCYLLA__PASSWORD": "scylla-secret",
            "FINGERPRINTER_SCYLLA__TLS_ENABLED": "true",
            "FINGERPRINTER_SCYLLA__TLS_CA_FILE": "/ca.pem",
            "FINGERPRINTER_REDIS__USERNAME": "fp_redis",
            "FINGERPRINTER_REDIS__PASSWORD": "redis-secret",
        }
    )
    assert (s.scylla.username, s.scylla.tls_enabled, s.scylla.tls_ca_file) == ("fp_app", True, "/ca.pem")
    assert s.redis.username == "fp_redis"
    text = repr(s)
    assert "scylla-secret" not in text
    assert "redis-secret" not in text


def test_defaults_keep_the_open_development_behaviour() -> None:
    cfg = ScyllaConfig()
    assert db_mod.auth_provider(cfg) is None
    assert db_mod.build_ssl_context(cfg) is None
    assert RedisConfig().username is None


def test_tls_context_always_verifies_and_checks_the_host() -> None:
    ctx = db_mod.build_ssl_context(ScyllaConfig(tls_enabled=True))
    assert ctx is not None
    assert ctx.verify_mode is ssl.CERT_REQUIRED
    assert ctx.check_hostname is True
    assert ctx.minimum_version >= ssl.TLSVersion.TLSv1_2


def test_a_missing_ca_file_fails_loudly_instead_of_falling_back_to_plaintext(tmp_path: Any) -> None:
    with pytest.raises(FileNotFoundError):
        db_mod.build_ssl_context(ScyllaConfig(tls_enabled=True, tls_ca_file=str(tmp_path / "nope.pem")))


def test_db_connect_passes_the_auth_provider_and_ssl_context(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, Any] = {}

    class FakeCluster:
        def __init__(self, **kwargs: Any) -> None:
            seen.update(kwargs)

        def connect(self) -> object:
            return object()

        def shutdown(self) -> None:
            pass

    monkeypatch.setattr(db_mod, "Cluster", FakeCluster)
    db_mod.Db.connect(ScyllaConfig(username="fp_app", password="pw", tls_enabled=True))
    assert seen["auth_provider"].username == "fp_app"
    assert seen["ssl_context"].verify_mode is ssl.CERT_REQUIRED


def test_coord_connect_sends_the_redis_acl_username(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, Any] = {}

    class FakeRedis:
        def __init__(self, **kwargs: Any) -> None:
            seen.update(kwargs)

        def register_script(self, _src: str) -> object:
            return lambda *a, **k: None

    monkeypatch.setattr(coord_mod.redis, "Redis", FakeRedis)
    coord_mod.Coord.connect(RedisConfig(username="fp_redis", password="pw"))
    assert seen["username"] == "fp_redis"
    assert seen["password"] == "pw"


class _FakeDb:
    keyspace = "fingerprinter"

    def __init__(self, keyspace_exists: bool) -> None:
        self.keyspace_exists = keyspace_exists
        self.ddl_calls: list[str] = []

    def one(self, cql: str, *_values: Any) -> dict[str, Any] | None:
        if "system_schema.keyspaces" in cql:
            return {"keyspace_name": self.keyspace} if self.keyspace_exists else None
        return {"column_name": "x"}  # every added column already exists

    def ddl(self, cql: str) -> None:
        self.ddl_calls.append(cql)


def test_migrate_does_not_need_create_keyspace_when_the_keyspace_exists() -> None:
    fake = _FakeDb(keyspace_exists=True)
    db_mod.migrate(fake, 1)  # type: ignore[arg-type]
    assert fake.ddl_calls  # the tables were still ensured
    assert not any("CREATE KEYSPACE" in c for c in fake.ddl_calls)


def test_migrate_creates_a_missing_keyspace() -> None:
    fake = _FakeDb(keyspace_exists=False)
    db_mod.migrate(fake, 1)  # type: ignore[arg-type]
    assert sum("CREATE KEYSPACE" in c for c in fake.ddl_calls) == 1
