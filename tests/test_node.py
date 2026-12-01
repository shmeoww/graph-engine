"""Тесты узла хранения: вершины и имитация отказа."""

import importlib.util
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

NODE_PATH = Path(__file__).resolve().parent.parent / "node" / "main.py"


@pytest.fixture
def client(tmp_path, monkeypatch):
    """Для каждого теста поднимаем узел с чистой временной БД."""
    monkeypatch.setenv("DB_PATH", str(tmp_path / "test.db"))
    spec = importlib.util.spec_from_file_location("node_main", NODE_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return TestClient(module.app)


def test_health(client):
    data = client.get("/health").json()
    assert data["status"] == "ok"
    assert data["vertices"] == 0
    assert data["edges"] == 0


def test_create_and_get_vertex(client):
    body = {"id": "anya", "label": "Person", "properties": {"name": "Аня"}}
    assert client.post("/vertex", json=body).status_code == 201
    result = client.get("/vertex/anya").json()
    assert result["label"] == "Person"
    assert result["properties"]["name"] == "Аня"


def test_duplicate_vertex_rejected(client):
    body = {"id": "anya", "label": "Person"}
    client.post("/vertex", json=body)
    assert client.post("/vertex", json=body).status_code == 409


def test_missing_vertex_returns_404(client):
    assert client.get("/vertex/nobody").status_code == 404


def test_invalid_input_rejected(client):
    assert client.post("/vertex", json={"id": "", "label": "Person"}).status_code == 422


def test_offline_mode_blocks_requests(client):
    client.post("/vertex", json={"id": "anya", "label": "Person"})
    client.post("/admin/mode", json={"offline": True})
    assert client.get("/vertex/anya").status_code == 503
    assert client.post("/vertex", json={"id": "boris", "label": "Person"}).status_code == 503
    # служебные пути по-прежнему отвечают
    health = client.get("/health").json()
    assert health["status"] == "offline"


def test_node_recovers_after_offline(client):
    client.post("/admin/mode", json={"offline": True})
    client.post("/admin/mode", json={"offline": False})
    assert client.post("/vertex", json={"id": "anya", "label": "Person"}).status_code == 201
    assert client.get("/health").json()["vertices"] == 1

def make_vertex(client, vertex_id):
    return client.post("/vertex", json={"id": vertex_id, "label": "Person"})


def test_create_edge_and_get_neighbors(client):
    make_vertex(client, "anya")
    # вершины boris на этом узле нет: она может лежать на другом узле
    edge = {"from_id": "anya", "to_id": "boris", "type": "FRIEND"}
    assert client.post("/edge", json=edge).status_code == 201
    result = client.get("/vertex/anya/neighbors").json()
    assert len(result["edges"]) == 1
    assert result["edges"][0]["to_id"] == "boris"
    assert client.get("/health").json()["edges"] == 1


def test_edge_requires_local_source_vertex(client):
    edge = {"from_id": "ghost", "to_id": "boris", "type": "FRIEND"}
    assert client.post("/edge", json=edge).status_code == 404


def test_duplicate_edge_rejected(client):
    make_vertex(client, "anya")
    edge = {"from_id": "anya", "to_id": "boris", "type": "FRIEND"}
    client.post("/edge", json=edge)
    assert client.post("/edge", json=edge).status_code == 409


def test_neighbors_filter_by_type(client):
    make_vertex(client, "anya")
    client.post("/edge", json={"from_id": "anya", "to_id": "boris", "type": "FRIEND"})
    client.post("/edge", json={"from_id": "anya", "to_id": "lab", "type": "WORKS_AT"})
    friends = client.get("/vertex/anya/neighbors", params={"type": "FRIEND"}).json()
    assert [e["to_id"] for e in friends["edges"]] == ["boris"]
    assert len(client.get("/vertex/anya/neighbors").json()["edges"]) == 2


def test_neighbors_of_missing_vertex_returns_404(client):
    assert client.get("/vertex/nobody/neighbors").status_code == 404

def test_lookup_returns_only_existing_vertices(client):
    make_vertex(client, "anya")
    make_vertex(client, "boris")
    result = client.post("/vertices/lookup", json={"ids": ["anya", "ghost", "boris"]}).json()
    assert sorted(v["id"] for v in result["vertices"]) == ["anya", "boris"]
    assert client.post("/vertices/lookup", json={"ids": []}).json()["vertices"] == []


def test_search_by_label_and_properties(client):
    client.post("/vertex", json={"id": "a", "label": "Person", "properties": {"city": "Тула"}})
    client.post("/vertex", json={"id": "b", "label": "Person", "properties": {"city": "Москва"}})
    client.post("/vertex", json={"id": "c", "label": "Org", "properties": {"city": "Тула"}})
    found = client.post("/search", json={"label": "Person", "properties": {"city": "Тула"}})
    assert [v["id"] for v in found.json()["vertices"]] == ["a"]
    everyone = client.post("/search", json={}).json()["vertices"]
    assert len(everyone) == 3