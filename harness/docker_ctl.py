"""Kill / start a docker compose service through the Docker Engine API on the mounted socket,
so the harness container can kill -9 a replica without a docker CLI inside it."""
from __future__ import annotations

import json

import httpx

SOCK = "/var/run/docker.sock"


def _client() -> httpx.Client:
    return httpx.Client(transport=httpx.HTTPTransport(uds=SOCK), base_url="http://docker", timeout=30)


def _container_id(c: httpx.Client, service: str) -> str:
    flt = json.dumps({"label": [f"com.docker.compose.service={service}"]})
    found = c.get("/containers/json", params={"all": "true", "filters": flt}).json()
    if not found:
        raise RuntimeError(f"no container for compose service {service!r}")
    return found[0]["Id"]


def kill9(service: str) -> None:
    with _client() as c:
        c.post(f"/containers/{_container_id(c, service)}/kill", params={"signal": "SIGKILL"}).raise_for_status()


def start(service: str) -> None:
    with _client() as c:
        r = c.post(f"/containers/{_container_id(c, service)}/start")
        if r.status_code not in (204, 304):
            r.raise_for_status()


if __name__ == "__main__":
    import sys
    {"kill9": kill9, "start": start}[sys.argv[1]](sys.argv[2])
