"""Интеграционные тесты координатора: два настоящих узла в памяти."""

import importlib.util
import sys
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "coordinator"))

import node_client  # noqa: E402
from partition import node_index  # noqa: E402


class RoutingTransport(httpx.AsyncBaseTransport):
    """Направляет запросы координатора в приложения узлов по имени хоста."""

    def __init__(self, apps):
        self.transports = {h: httpx.ASGITransport(app=a) for h, a in apps.items()}

    async def handle_async_request(self, request):
        return await self.transports[request.url.host].handle_async_request(request)


def load(name, path, monkeypatch, **env):
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def cluster(tmp_path, monkeypatch):
    node1 = load("n1", ROOT / "node" / "main.py", monkeypatch,
                 NODE_ID="1", DB_PATH=str(tmp_path / "n1.db"))
    node2 = load("n2", ROOT / "node" / "main.py", monkeypatch,
                 NODE_ID="2", DB_PATH=str(tmp_path / "n2.db"))
    coordinator = load("coord", ROOT / "coordinator" / "main.py", monkeypatch,
                       NODES="http://node1:8000,http://node2:8000")
    node_client.client = httpx.AsyncClient(
        transport=RoutingTransport({"node1": node1.app, "node2": node2.app})
    )
    return TestClient(coordinator.app), [node1, node2]


def id_for_node(index, prefix="v"):
    """Подбирает идентификатор, который попадёт на заданный узел."""
    for i in range(1000):
        candidate = f"{prefix}{i}"
        if node_index(candidate, 2) == index:
            return candidate


def test_vertices_are_routed_by_hash(cluster):
    client, nodes = cluster
    a, b = id_for_node(0), id_for_node(1)
    assert client.post("/vertex", json={"id": a, "label": "Person"}).json()["node"] == "1"
    assert client.post("/vertex", json={"id": b, "label": "Person"}).json()["node"] == "2"
    assert client.get(f"/vertex/{a}").json()["node"] == "1"
    assert client.get(f"/vertex/{b}").json()["node"] == "2"


def test_vertex_stored_only_on_owner_node(cluster):
    client, nodes = cluster
    a = id_for_node(0)
    client.post("/vertex", json={"id": a, "label": "Person"})
    health = client.get("/health").json()["nodes"]
    assert health[0]["vertices"] == 1
    assert health[1]["vertices"] == 0


def test_route_endpoint(cluster):
    client, _ = cluster
    b = id_for_node(1)
    assert client.get(f"/route/{b}").json()["node_index"] == 1


def test_cross_node_edge_and_neighbors(cluster):
    client, _ = cluster
    a, b = id_for_node(0), id_for_node(1)
    client.post("/vertex", json={"id": a, "label": "Person"})
    client.post("/vertex", json={"id": b, "label": "Person"})
    edge = {"from_id": a, "to_id": b, "type": "FRIEND"}
    assert client.post("/edge", json=edge).status_code == 201
    result = client.get(f"/vertex/{a}/neighbors").json()
    assert result["node"] == "1"
    assert result["edges"][0]["to_id"] == b


def test_edge_to_missing_target_rejected(cluster):
    client, _ = cluster
    a = id_for_node(0)
    client.post("/vertex", json={"id": a, "label": "Person"})
    edge = {"from_id": a, "to_id": id_for_node(1, "ghost"), "type": "FRIEND"}
    response = client.post("/edge", json=edge)
    assert response.status_code == 404
    assert "Target" in response.json()["detail"]


def test_offline_node_returns_503_but_other_node_works(cluster):
    client, nodes = cluster
    a, b = id_for_node(0), id_for_node(1)
    nodes[1].state["offline"] = True
    assert client.post("/vertex", json={"id": b, "label": "Person"}).status_code == 503
    assert client.post("/vertex", json={"id": a, "label": "Person"}).status_code == 201


def test_health_shows_offline_node(cluster):
    client, nodes = cluster
    nodes[1].state["offline"] = True
    statuses = [n["status"] for n in client.get("/health").json()["nodes"]]
    assert statuses == ["ok", "offline"]


def test_invalid_vertex_rejected_by_coordinator(cluster):
    client, _ = cluster
    assert client.post("/vertex", json={"id": "", "label": "x"}).status_code == 422