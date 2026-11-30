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