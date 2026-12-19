"""Run the opt-in native gate against throwaway, loopback-only, pinned containers."""

import os
import secrets
import subprocess
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager

import psycopg
from redis import Redis
from redis.exceptions import RedisError


def docker(*args: str, env: dict[str, str]) -> str:
    result = subprocess.run(
        ["docker", *args], env=env, text=True, check=True, stdout=subprocess.PIPE, timeout=45
    )
    return result.stdout.strip()


@contextmanager
def container(
    image: str, port: int, args: list[str], env: dict[str, str]
) -> Iterator[tuple[str, str]]:
    cid = docker(
        "run", "--rm", "--pull=never", "-d", "-p", f"127.0.0.1::{port}", *args, image, env=env
    )
    try:
        assigned = docker("port", cid, f"{port}/tcp", env=env)
        host, external = assigned.rsplit(":", 1)
        if host != "127.0.0.1" or not external.isdecimal():
            raise RuntimeError("Invalid disposable port")
        yield cid, external
    finally:
        docker("stop", "--time", "3", cid, env=env)


def main() -> int:
    env = os.environ | {
        "POSTGRES_PASSWORD": secrets.token_hex(32),
        "WAREHOUSE_RO_PASSWORD": secrets.token_hex(32),
        "POSTGRES_USER": "adh_test",
        "EXPORT_TEST_PASSWORD": secrets.token_hex(32),
    }
    # Optional high-volume run needs space for the raw batch, shadow, WAL and verification.
    quarter = int(env.get("ATLAS_TEST_PERIOD_ORDERS", "1003")) * 3
    finance = int(env.get("ATLAS_TEST_FINANCE_ROWS", "1003"))
    capacity = int(env.get("ATLAS_TEST_CAPACITY_ORDERS", "1003"))
    soak = int(env.get("ATLAS_TEST_CAPACITY_SECONDS", "3"))
    notices = int(env.get("ATLAS_TEST_LANE_NOTICES", "12")) * int(
        env.get("ATLAS_TEST_LANE_ROUNDS", "1")
    )
    large = (
        int(env.get("ATLAS_TEST_EXPORT_ROWS", "100003")) > 125_000
        or finance > 25000
        or capacity > 25000
    )
    flags = [
        "-e",
        "POSTGRES_PASSWORD",
        "-e",
        "WAREHOUSE_RO_PASSWORD",
        "-e",
        "POSTGRES_USER",
        "-e",
        "EXPORT_TEST_PASSWORD",
    ]
    if quarter > 25000 or finance > 250_003 or capacity > 125_000 or soak > 120 or notices > 1000:
        # Let Docker remove a disk-backed anonymous volume with --rm. A million
        # orders plus two million journal rows should not consume host RAM as tmpfs.
        flags.extend(["--volume", "/var/lib/postgresql/data"])
    else:
        size = "3072m" if finance > 125000 else "2048m" if large else "512m"
        flags.extend(["--tmpfs", "/var/lib/postgresql/data:rw,size=" + size])
    with (
        container("postgres:17.8-alpine", 5432, flags, env) as (pg, port),
        container("redis:8.2.10-alpine", 6379, [], env) as (_, redis_port),
    ):
        root = f"postgresql://adh_test:{env['POSTGRES_PASSWORD']}@127.0.0.1:{port}"
        with Redis(host="127.0.0.1", port=int(redis_port), socket_timeout=2) as redis:
            for _ in range(100):
                try:
                    with psycopg.connect(root + "/postgres", connect_timeout=2):
                        if redis.ping():
                            break
                except (psycopg.OperationalError, RedisError):
                    time.sleep(0.25)
            else:
                raise RuntimeError("Disposable infrastructure did not become ready")
        with open("deploy/init-db.sql", "rb") as source:
            subprocess.run(
                [
                    "docker",
                    "exec",
                    "-i",
                    pg,
                    "psql",
                    "-v",
                    "ON_ERROR_STOP=1",
                    "-U",
                    "adh_test",
                    "-d",
                    "postgres",
                ],
                input=source.read()
                + (
                    b"\n\\getenv export_test_password EXPORT_TEST_PASSWORD\n"
                    b"CREATE ROLE atlas_export_worker LOGIN NOINHERIT PASSWORD :'export_test_password';\n"
                    b"GRANT CONNECT ON DATABASE control_plane TO atlas_export_worker;\n"
                ),
                stdout=subprocess.DEVNULL,
                check=True,
                timeout=30,
                env=env,
            )
        env.update(
            ATLAS_INTEGRATION_CONTROL_PLANE_DSN=root + "/control_plane",
            ATLAS_INTEGRATION_EXPORT_DSN=f"postgresql://atlas_export_worker:{env['EXPORT_TEST_PASSWORD']}@127.0.0.1:{port}/control_plane",
            ATLAS_INTEGRATION_WAREHOUSE_WRITER_DSN=root + "/warehouse",
            ATLAS_INTEGRATION_WAREHOUSE_RO_DSN=f"postgresql://warehouse_ro:{env['WAREHOUSE_RO_PASSWORD']}@127.0.0.1:{port}/warehouse",
            ATLAS_INTEGRATION_REDIS_HOST="127.0.0.1",
            ATLAS_INTEGRATION_REDIS_PORT=redis_port,
        )
        return subprocess.run(
            [sys.executable, "-m", "pytest", "-m", "integration", "-v", "tests/integration"],
            env=env,
            # Whole pytest process only. Database statement limits remain unchanged.
            timeout=28800
            if quarter > 25000
            else 3600
            if finance > 250_003 or soak > 120 or notices > 1000
            else 1800
            if large
            else 600,
        ).returncode


if __name__ == "__main__":
    raise SystemExit(main())
