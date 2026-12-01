"""Общая фикстура: координатор и два настоящих узла в памяти."""

import httpx
import pytest
from fastapi.testclient import TestClient

from helpers import ROOT, RoutingTransport, load  # добавляет coordinator/ в sys.path

import node_client  # noqa: E402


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

@pytest.fixture
def node(tmp_path, monkeypatch):
    """Один узел хранения с чистой БД."""
    module = load("single_node", ROOT / "node" / "main.py", monkeypatch,
                  NODE_ID="1", DB_PATH=str(tmp_path / "single.db"))
    return TestClient(module.app)