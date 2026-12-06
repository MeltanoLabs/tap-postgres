from __future__ import annotations

import os
from dataclasses import asdict
from pathlib import Path

import pytest
from psycopg2.extensions import parse_dsn
from sqlalchemy.engine import make_url

from tap_postgres.connection_parameters import ConnectionParameters


def _base_config(tmp_path: Path) -> dict:
    return {
        "host": "localhost",
        "port": 5432,
        "user": "postgres",
        "password": "postgres",
        "database": "postgres",
        "ssl_enable": False,
        "ssl_client_certificate_enable": False,
        "ssl_mode": "verify-full",
        "ssl_storage_directory": str(tmp_path / "secrets"),
    }


def test_base_connection_parameters(tmp_path: Path) -> None:
    parameters = ConnectionParameters.from_tap_config(_base_config(tmp_path))

    assert asdict(parameters) == {
        "host": "localhost",
        "port": 5432,
        "database": "postgres",
        "user": "postgres",
        "password": "postgres",
        "drivername": "postgresql+psycopg2",
        "options": {"application_name": "tap_postgres"},
    }


def test_connection_parameters_from_sqlalchemy_url_sets_drivername(tmp_path: Path) -> None:
    cfg = _base_config(tmp_path)
    cfg.update(
        {
            "sqlalchemy_url": "postgresql+my_custom_driver://user:pass@localhost:5432/postgres",
        }
    )

    parameters = ConnectionParameters.from_tap_config(cfg)
    assert parameters.drivername == "postgresql+my_custom_driver"


def test_connection_parameters_from_complex_sqlalchemy_url(tmp_path: Path) -> None:
    """This was taken from a comment by @mateusz.

    https://github.com/MeltanoLabs/tap-postgres/issues/737#issuecomment-3986701467.
    """
    cfg = _base_config(tmp_path)
    cfg.update(
        {
            "sqlalchemy_url": "awspostgres+psycopg://ABCDEF%3Asys_user:password@datawarehouse.abcdef.ap-southeast-2.rds.amazonaws.com:5432/datawarehouse?sslmode=verify-full&sslrootcert=crt%2Fap-southeast-2-bundle.pem",
        }
    )

    parameters = ConnectionParameters.from_tap_config(cfg)
    assert parameters.drivername == "awspostgres+psycopg"
    assert parameters.host == "datawarehouse.abcdef.ap-southeast-2.rds.amazonaws.com"
    assert parameters.port == 5432
    assert parameters.database == "datawarehouse"
    assert parameters.user == "ABCDEF:sys_user"
    assert parameters.password == "password"
    assert parameters.options == {
        "application_name": "tap_postgres",  # Added by us
        "sslmode": "verify-full",
        "sslrootcert": "crt/ap-southeast-2-bundle.pem",
    }
    assert (
        parameters.render_as_sqlalchemy_url()
        == (
            "awspostgres+psycopg://ABCDEF%3Asys_user:password"  # username + password (encoded)
            "@datawarehouse.abcdef.ap-southeast-2.rds.amazonaws.com:5432"  # host + port
            "/datawarehouse"  # database
            "?application_name=tap_postgres&sslmode=verify-full&sslrootcert=crt%2Fap-southeast-2-bundle.pem"  # options  # noqa: E501
        )
    )
    assert parse_dsn(parameters.render_as_psycopg2_dsn()) == parse_dsn(
        "host=datawarehouse.abcdef.ap-southeast-2.rds.amazonaws.com "
        "port=5432 "
        "dbname=datawarehouse "
        "user=ABCDEF:sys_user "
        "password=password "
        "application_name=tap_postgres "
        "sslmode=verify-full "
        "sslrootcert=crt/ap-southeast-2-bundle.pem"
    )


def test_connection_parameters_ssl_require_sets_sslmode_only(
    tmp_path: Path,
) -> None:
    cfg = _base_config(tmp_path)
    cfg.update({"ssl_enable": True, "ssl_mode": "require"})

    parameters = ConnectionParameters.from_tap_config(cfg)
    assert parameters.options == {
        "application_name": "tap_postgres",
        "sslmode": "require",
    }


def test_connection_parameters_writes_rootcert_when_verify_full(
    tmp_path: Path,
) -> None:
    cfg = _base_config(tmp_path)
    cfg.update(
        {
            "ssl_enable": True,
            "ssl_mode": "verify-full",
            "ssl_certificate_authority": "---ROOTCERT---",
        }
    )

    parameters = ConnectionParameters.from_tap_config(cfg)
    assert parameters.options["sslmode"] == "verify-full"

    rootcert_path = Path(parameters.options["sslrootcert"])
    assert rootcert_path.is_file()
    assert rootcert_path.read_text(encoding="utf-8") == "---ROOTCERT---"


def test_connection_parameters_uses_existing_ca_path(tmp_path: Path) -> None:
    ca_path = tmp_path / "ca.crt"
    ca_path.write_text("CA", encoding="utf-8")

    cfg = _base_config(tmp_path)
    cfg.update(
        {
            "ssl_enable": True,
            "ssl_mode": "verify-ca",
            "ssl_certificate_authority": str(ca_path),
        }
    )

    parameters = ConnectionParameters.from_tap_config(cfg)
    assert parameters.options["sslrootcert"] == str(ca_path)


def test_connection_parameters_writes_client_cert_and_key(tmp_path: Path) -> None:
    cfg = _base_config(tmp_path)
    cfg.update(
        {
            "ssl_client_certificate_enable": True,
            "ssl_client_certificate": "---CERT---",
            "ssl_client_private_key": "---PKEY---",
        }
    )

    parameters = ConnectionParameters.from_tap_config(cfg)

    cert_path = Path(parameters.options["sslcert"])
    key_path = Path(parameters.options["sslkey"])

    assert cert_path.is_file()
    assert cert_path.read_text(encoding="utf-8") == "---CERT---"

    assert key_path.is_file()
    assert key_path.read_text(encoding="utf-8") == "---PKEY---"

    # Private keys must not be world-readable.
    mode = os.stat(key_path).st_mode & 0o777
    assert mode == 0o600


def test_connection_parameters_from_sqlalchemy_url_parses_fields(
    tmp_path: Path,
) -> None:
    cfg = {
        "sqlalchemy_url": (
            "postgresql://user:pass@db.example.com:5439/mydb"
            "?sslmode=require&application_name=another-name&connect_timeout=5"
        ),
        # These would normally enable SSL, but must be ignored when sqlalchemy_url is used.
        "ssl_enable": True,
        "ssl_mode": "verify-full",
        "ssl_certificate_authority": "---ROOTCERT---",
        "ssl_storage_directory": str(tmp_path / "secrets"),
    }

    parameters = ConnectionParameters.from_tap_config(cfg)

    assert asdict(parameters) == {
        "host": "db.example.com",
        "port": 5439,
        "database": "mydb",
        "user": "user",
        "password": "pass",
        "drivername": "postgresql",
        "options": {
            "application_name": "another-name",
            "sslmode": "require",
            "connect_timeout": "5",
        },
    }


def test_from_sqlalchemy_url_default_port() -> None:
    cfg = {
        "sqlalchemy_url": ("postgresql://user:pass@localhost/mydb"),
    }

    parameters = ConnectionParameters.from_tap_config(cfg)
    assert parameters.port == 5432


def test_from_sqlalchemy_url_and_preserves_ssl_paths(tmp_path: Path) -> None:
    rootcert = tmp_path / "root.crt"
    rootcert.write_text("CA", encoding="utf-8")

    cfg = {
        "sqlalchemy_url": (
            f"postgresql://user:pass@localhost/mydb?sslmode=verify-full&sslrootcert={rootcert}"
        ),
    }

    parameters = ConnectionParameters.from_tap_config(cfg)
    assert parameters.options == {
        "application_name": "tap_postgres",
        "sslmode": "verify-full",
        "sslrootcert": str(rootcert),
    }


def test_renders_as_sqlalchemy_url(tmp_path: Path) -> None:
    cfg = _base_config(tmp_path)
    cfg.update(
        {
            "ssl_enable": True,
            "ssl_mode": "require",
        }
    )

    parameters = ConnectionParameters.from_tap_config(cfg)
    sqlalchemy_url = parameters.render_as_sqlalchemy_url()

    assert sqlalchemy_url == (
        "postgresql+psycopg2://postgres:postgres@localhost:5432/postgres"
        "?application_name=tap_postgres&sslmode=require"
    )


def test_renders_as_psycopg2_dsn(tmp_path: Path) -> None:
    cfg = _base_config(tmp_path)
    cfg.update(
        {
            "ssl_enable": True,
            "ssl_mode": "require",
        }
    )

    parameters = ConnectionParameters.from_tap_config(cfg)
    dsn = parameters.render_as_psycopg2_dsn()

    assert parse_dsn(dsn) == parse_dsn(
        "host=localhost port=5432 dbname=postgres user=postgres password=postgres "
        "application_name=tap_postgres sslmode=require"
    )


@pytest.mark.parametrize("drivername", ["postgresql+psycopg2", "awspostgres+psycopg"])
def test_with_host_and_port(drivername):
    """Unit test for ConnectionParameters.with_host_and_port method."""
    # Create original connection parameters (pointing to remote database)
    original = ConnectionParameters(
        host="remote-db.example.com",
        port=5432,
        database="testdb",
        user="testuser",
        password="testpass",
        options={"sslmode": "require", "application_name": "tap_postgres"},
        drivername=drivername,
    )

    ssh_tunnel_host = "127.0.0.1"
    ssh_tunnel_port = 12345

    # Simulate what ssh_tunnel_connect does: update to tunnel's local bind address
    updated = original.with_host_and_port(
        host=ssh_tunnel_host,  # tunnel's local_bind_host
        port=ssh_tunnel_port,  # tunnel's local_bind_port
    )

    assert updated.host == ssh_tunnel_host
    assert updated.port == ssh_tunnel_port

    # Verify other parameters are preserved
    assert updated.database == original.database == "testdb"
    assert updated.user == original.user == "testuser"
    assert updated.password == original.password == "testpass"
    assert (
        updated.options
        == original.options
        == {"sslmode": "require", "application_name": "tap_postgres"}
    )

    # Verify original parameters are unchanged (immutability check)
    assert original.host == "remote-db.example.com"
    assert original.port == 5432

    # Verify the connection strings use the tunnel address
    sqlalchemy_url = updated.render_as_sqlalchemy_url()
    psycopg2_dsn = updated.render_as_psycopg2_dsn()

    assert make_url(sqlalchemy_url).drivername == drivername
    assert ssh_tunnel_host in sqlalchemy_url
    assert str(ssh_tunnel_port) in sqlalchemy_url
    assert original.host not in sqlalchemy_url

    assert f"host={ssh_tunnel_host}" in psycopg2_dsn
    assert f"port={ssh_tunnel_port}" in psycopg2_dsn
    assert original.host not in psycopg2_dsn


@pytest.mark.parametrize(
    ("authority", "query", "expected_host", "expected_port"),
    [
        ("unused.example.invalid", "host=actual.example.invalid", "actual.example.invalid", "5432"),
        (
            "",
            "host=primary.example.invalid:5433&host=standby.example.invalid:5434",
            "primary.example.invalid,standby.example.invalid",
            "5433,5434",
        ),
        ("", "host=/tmp/example-socket", "/tmp/example-socket", "5432"),
    ],
)
def test_logical_replication_uses_database_endpoints_from_url(
    authority,
    query,
    expected_host,
    expected_port,
):
    parameters = ConnectionParameters.from_tap_config(
        {
            "sqlalchemy_url": f"postgresql+psycopg2://example:dummy@{authority}/warehouse?{query}",
        }
    )

    dsn = parse_dsn(parameters.render_as_psycopg2_dsn())

    assert dsn["host"] == expected_host
    assert dsn.get("port", "5432") == expected_port


def test_ssh_rebinding_replaces_query_endpoints() -> None:
    parameters = ConnectionParameters.from_tap_config(
        {
            "sqlalchemy_url": (
                "awspostgres+psycopg://example:dummy@unused.example.invalid/warehouse"
                "?host=actual.example.invalid&hostaddr=192.0.2.20&port=5433&sslmode=require"
            ),
        }
    )
    assert parameters.ssh_remote_address() == ("192.0.2.20", 5433)

    forwarded = parameters.with_host_and_port(host="127.0.0.1", port=15432)
    url = make_url(forwarded.render_as_sqlalchemy_url())
    dsn = parse_dsn(forwarded.render_as_psycopg2_dsn())

    assert (url.drivername, url.host, url.port) == ("awspostgres+psycopg", "127.0.0.1", 15432)
    assert {"host", "hostaddr", "port"}.isdisjoint(url.query)
    assert (dsn["host"], dsn["port"], dsn["sslmode"]) == ("127.0.0.1", "15432", "require")
    assert "hostaddr" not in dsn


@pytest.mark.parametrize("query", ["host=/tmp/example-socket", "host=first&host=second"])
def test_ssh_requires_a_single_tcp_endpoint(query: str) -> None:
    parameters = ConnectionParameters.from_tap_config(
        {
            "sqlalchemy_url": f"postgresql+psycopg2://example:dummy@/warehouse?{query}",
        }
    )

    with pytest.raises(ValueError, match="requires one PostgreSQL TCP host and port"):
        parameters.ssh_remote_address()
