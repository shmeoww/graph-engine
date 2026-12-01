"""Тесты менеджера транзакций координатора: протокол 2PC на двух узлах."""

import httpx
from fastapi.testclient import TestClient

import node_client
from helpers import FlakyTransport, id_for_node


def begin(client):
    return client.post("/tx/begin").json()["tx_id"]


def add(client, tx_id, query):
    return client.post(f"/tx/{tx_id}/query", json={"query": query})


def commit(client, tx_id):
    return client.post(f"/tx/{tx_id}/commit")


def events(response, name):
    return [e for e in response.json()["events"] if e["event"] == name]


def pending(client):
    return [n["pending_transactions"] for n in client.get("/health").json()["nodes"]]


def cross_node_transaction(client):
    """Транзакция: вершины на разных узлах и ребро между ними."""
    a, b = id_for_node(0), id_for_node(1)
    tx = begin(client)
    add(client, tx, f"CREATE ({a}:Person)")
    add(client, tx, f"CREATE ({b}:Person)")
    add(client, tx, f"CREATE ({a})-[:FRIEND]->({b})")
    return tx, a, b


def test_commit_across_two_nodes(cluster):
    client, _ = cluster
    tx, a, b = cross_node_transaction(client)
    response = commit(client, tx)
    assert response.json()["state"] == "committed"
    assert {e["detail"] for e in events(response, "PREPARE")} == {"YES"}
    assert len(events(response, "COMMIT")) == 2
    assert client.get(f"/vertex/{a}").json()["node"] == "1"
    assert client.get(f"/vertex/{b}").json()["node"] == "2"
    assert client.get(f"/vertex/{a}/neighbors").json()["edges"][0]["to_id"] == b
    assert pending(client) == [0, 0]


def test_nothing_changes_before_commit(cluster):
    client, _ = cluster
    tx, a, b = cross_node_transaction(client)
    assert client.get(f"/vertex/{a}").status_code == 404
    assert client.get(f"/vertex/{b}").status_code == 404
    assert pending(client) == [0, 0]


def test_rollback_before_commit(cluster):
    client, _ = cluster
    tx, a, _ = cross_node_transaction(client)
    assert client.post(f"/tx/{tx}/rollback").json()["state"] == "aborted"
    assert client.get(f"/vertex/{a}").status_code == 404
    # после отката COMMIT ничего не делает
    assert commit(client, tx).json()["state"] == "aborted"
    assert client.get(f"/vertex/{a}").status_code == 404


def test_no_vote_aborts_whole_transaction(cluster):
    client, _ = cluster
    a, b = id_for_node(0), id_for_node(1)
    client.post("/vertex", json={"id": b, "label": "Person"})  # b уже существует на узле 2
    tx = begin(client)
    add(client, tx, f"CREATE ({a}:Person)")
    add(client, tx, f"CREATE ({b}:Person)")
    response = commit(client, tx)
    data = response.json()
    assert data["state"] == "aborted"
    assert "node 2" in data["reason"]
    assert client.get(f"/vertex/{a}").status_code == 404  # узел 1 тоже откатился
    assert pending(client) == [0, 0]
    assert len(events(response, "ROLLBACK")) == 2


def test_unavailable_node_at_prepare_aborts(cluster):
    client, nodes = cluster
    tx, a, b = cross_node_transaction(client)
    nodes[1].state["offline"] = True
    response = commit(client, tx)
    data = response.json()
    assert data["state"] == "aborted"
    assert "node 2" in data["reason"]
    assert client.get(f"/vertex/{a}").status_code == 404
    assert data["unresolved"] == ["node 2"]  # ROLLBACK недоступному узлу не дошёл

    # узел вернулся: повторная отправка ROLLBACK завершает очистку
    nodes[1].state["offline"] = False
    retried = client.post(f"/tx/{tx}/retry").json()
    assert retried["unresolved"] == []
    # опоздавший PREPARE на этом узле больше не пройдёт
    state = TestClient(nodes[1].app).get(f"/tx/{tx}").json()
    assert state["state"] == "aborted"


def test_timeout_at_prepare_aborts(cluster):
    client, nodes = cluster
    apps = {"node1": nodes[0].app, "node2": nodes[1].app}
    node_client.client = httpx.AsyncClient(transport=FlakyTransport(
        apps, lambda r: r.url.host == "node2" and r.url.path == "/tx/prepare"))
    tx, a, _ = cross_node_transaction(client)
    data = commit(client, tx).json()
    assert data["state"] == "aborted"
    assert "unavailable or timed out" in data["reason"]
    assert client.get(f"/vertex/{a}").status_code == 404


def test_missing_edge_target_aborts_before_prepare(cluster):
    client, _ = cluster
    a = id_for_node(0)
    tx = begin(client)
    add(client, tx, f"CREATE ({a}:Person)")
    add(client, tx, f"CREATE ({a})-[:FRIEND]->(ghost)")
    response = commit(client, tx)
    assert response.json()["state"] == "aborted"
    assert "Target vertex" in response.json()["reason"]
    assert events(response, "PREPARE") == []  # узлам ничего не отправлялось
    assert pending(client) == [0, 0]


def test_failure_in_commit_phase_leaves_in_doubt_and_retry_completes(cluster):
    client, nodes = cluster
    apps = {"node1": nodes[0].app, "node2": nodes[1].app}
    broken = {"on": True}
    node_client.client = httpx.AsyncClient(transport=FlakyTransport(
        apps, lambda r: broken["on"] and r.url.host == "node2" and r.url.path == "/tx/commit"))

    tx, a, b = cross_node_transaction(client)
    data = commit(client, tx).json()
    assert data["state"] == "in_doubt"
    assert data["decision"] == "commit"
    assert data["unresolved"] == ["node 2"]
    assert client.get(f"/vertex/{a}").status_code == 200   # узел 1 применил
    assert client.get(f"/vertex/{b}").status_code == 404   # узел 2 ещё нет
    assert pending(client) == [0, 1]                        # но он помнит транзакцию

    broken["on"] = False
    finished = client.post(f"/tx/{tx}/retry").json()
    assert finished["state"] == "committed"
    assert finished["unresolved"] == []
    assert client.get(f"/vertex/{b}").status_code == 200
    assert pending(client) == [0, 0]


def test_commit_is_idempotent(cluster):
    client, _ = cluster
    tx, a, _ = cross_node_transaction(client)
    commit(client, tx)
    again = commit(client, tx)
    assert again.json()["state"] == "committed"
    assert client.get("/health").json()["nodes"][0]["vertices"] == 1


def test_second_transaction_with_same_vertex_aborts(cluster):
    client, _ = cluster
    a = id_for_node(0)
    tx1, tx2 = begin(client), begin(client)
    add(client, tx1, f"CREATE ({a}:Person)")
    add(client, tx2, f"CREATE ({a}:Person)")
    assert commit(client, tx1).json()["state"] == "committed"
    second = commit(client, tx2).json()
    assert second["state"] == "aborted"
    assert "already exists" in second["reason"]


def test_empty_transaction_rejected(cluster):
    client, _ = cluster
    assert commit(client, begin(client)).status_code == 422


def test_only_create_statements_allowed(cluster):
    client, _ = cluster
    tx = begin(client)
    assert add(client, tx, "MATCH (x) RETURN x").status_code == 422
    assert add(client, tx, "DELETE (a)").status_code == 422


def test_cannot_add_to_finished_transaction(cluster):
    client, _ = cluster
    tx, _, _ = cross_node_transaction(client)
    commit(client, tx)
    assert add(client, tx, f"CREATE ({id_for_node(0, 'z')}:Person)").status_code == 409


def test_unknown_transaction_returns_404(cluster):
    client, _ = cluster
    assert client.get("/tx/nope").status_code == 404
    assert commit(client, "nope").status_code == 404


def test_retry_without_unresolved_nodes_rejected(cluster):
    client, _ = cluster
    tx, _, _ = cross_node_transaction(client)
    commit(client, tx)
    assert client.post(f"/tx/{tx}/retry").status_code == 409


def test_list_transactions_newest_first(cluster):
    client, _ = cluster
    first, second = begin(client), begin(client)
    listed = client.get("/tx").json()["transactions"]
    assert [t["tx_id"] for t in listed] == [second, first]