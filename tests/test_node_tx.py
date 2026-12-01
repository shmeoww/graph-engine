"""Тесты узла как участника транзакции: prepare, commit, rollback."""

from fastapi.testclient import TestClient

from helpers import ROOT, load


def vertex_op(vertex_id, label="Person", **properties):
    return {"type": "create_vertex",
            "vertex": {"id": vertex_id, "label": label, "properties": properties}}


def edge_op(from_id, to_id, edge_type="FRIEND"):
    return {"type": "create_edge",
            "edge": {"from_id": from_id, "to_id": to_id, "type": edge_type}}


def prepare(node, tx_id, operations):
    return node.post("/tx/prepare", json={"tx_id": tx_id, "operations": operations})


def commit(node, tx_id):
    return node.post("/tx/commit", json={"tx_id": tx_id})


def rollback(node, tx_id):
    return node.post("/tx/rollback", json={"tx_id": tx_id})


def test_prepare_votes_yes_and_data_stays_invisible(node):
    response = prepare(node, "tx1", [vertex_op("anya")])
    assert response.json()["vote"] == "YES"
    # до COMMIT вершину не видно ни при чтении, ни при поиске
    assert node.get("/vertex/anya").status_code == 404
    assert node.post("/search", json={}).json()["vertices"] == []
    health = node.get("/health").json()
    assert health["vertices"] == 0
    assert health["pending_transactions"] == 1


def test_commit_applies_operations(node):
    # ребро может ссылаться на вершину, созданную ранее в этой же транзакции
    prepare(node, "tx1", [vertex_op("anya", name="Аня"), edge_op("anya", "gleb")])
    result = commit(node, "tx1").json()
    assert result["state"] == "committed"
    assert result["applied"] == 2
    assert node.get("/vertex/anya").json()["properties"]["name"] == "Аня"
    assert node.get("/vertex/anya/neighbors").json()["edges"][0]["to_id"] == "gleb"
    assert node.get("/health").json()["pending_transactions"] == 0


def test_rollback_discards_operations(node):
    prepare(node, "tx1", [vertex_op("anya")])
    assert rollback(node, "tx1").json()["state"] == "aborted"
    assert node.get("/vertex/anya").status_code == 404
    assert node.get("/health").json()["pending_transactions"] == 0
    # откатанную транзакцию зафиксировать нельзя
    assert commit(node, "tx1").status_code == 409


def test_prepare_votes_no_if_vertex_exists(node):
    node.post("/vertex", json={"id": "anya", "label": "Person"})
    vote = prepare(node, "tx1", [vertex_op("anya")]).json()
    assert vote["vote"] == "NO"
    assert "already exists" in vote["reason"]
    assert node.get("/health").json()["pending_transactions"] == 0


def test_prepare_votes_no_if_edge_source_missing(node):
    vote = prepare(node, "tx1", [edge_op("ghost", "gleb")]).json()
    assert vote["vote"] == "NO"
    assert "Source vertex" in vote["reason"]


def test_prepare_votes_no_for_duplicate_inside_transaction(node):
    vote = prepare(node, "tx1", [vertex_op("anya"), vertex_op("anya")]).json()
    assert vote["vote"] == "NO"
    assert "duplicated" in vote["reason"]


def test_conflicting_transactions_reserve_ids(node):
    assert prepare(node, "tx1", [vertex_op("anya")]).json()["vote"] == "YES"
    second = prepare(node, "tx2", [vertex_op("anya")]).json()
    assert second["vote"] == "NO"
    assert "reserved" in second["reason"]
    # после отката первой транзакции id снова свободен
    rollback(node, "tx1")
    assert prepare(node, "tx3", [vertex_op("anya")]).json()["vote"] == "YES"


def test_direct_write_respects_reservation(node):
    prepare(node, "tx1", [vertex_op("anya")])
    response = node.post("/vertex", json={"id": "anya", "label": "Person"})
    assert response.status_code == 409
    assert "reserved" in response.json()["detail"]


def test_prepare_is_idempotent(node):
    assert prepare(node, "tx1", [vertex_op("anya")]).json()["vote"] == "YES"
    assert prepare(node, "tx1", [vertex_op("anya")]).json()["vote"] == "YES"
    commit(node, "tx1")
    assert node.get("/health").json()["vertices"] == 1


def test_commit_is_idempotent(node):
    prepare(node, "tx1", [vertex_op("anya")])
    assert commit(node, "tx1").json()["state"] == "committed"
    assert commit(node, "tx1").json()["state"] == "committed"
    assert node.get("/health").json()["vertices"] == 1


def test_commit_of_unknown_transaction_returns_404(node):
    assert commit(node, "nope").status_code == 404


def test_late_prepare_after_rollback_is_refused(node):
    rollback(node, "tx1")
    vote = prepare(node, "tx1", [vertex_op("anya")]).json()
    assert vote["vote"] == "NO"
    assert "aborted" in vote["reason"]


def test_transaction_state_endpoint(node):
    prepare(node, "tx1", [vertex_op("anya"), vertex_op("boris")])
    state = node.get("/tx/tx1").json()
    assert state["state"] == "prepared"
    assert state["pending_operations"] == 2
    commit(node, "tx1")
    assert node.get("/tx/tx1").json()["state"] == "committed"
    assert node.get("/tx/missing").status_code == 404


def test_transaction_endpoints_blocked_when_offline(node):
    node.post("/admin/mode", json={"offline": True})
    assert prepare(node, "tx1", [vertex_op("anya")]).status_code == 503
    assert commit(node, "tx1").status_code == 503
    node.post("/admin/mode", json={"offline": False})
    assert prepare(node, "tx1", [vertex_op("anya")]).json()["vote"] == "YES"


def test_invalid_operations_rejected(node):
    assert node.post("/tx/prepare", json={"tx_id": "tx1", "operations": []}).status_code == 422
    bad = {"tx_id": "tx1", "operations": [{"type": "delete_vertex", "id": "a"}]}
    assert node.post("/tx/prepare", json=bad).status_code == 422


def test_prepared_transaction_survives_node_restart(tmp_path, monkeypatch):
    db = str(tmp_path / "restart.db")
    node_path = ROOT / "node" / "main.py"
    first = TestClient(load("first", node_path, monkeypatch, NODE_ID="1", DB_PATH=db).app)
    prepare(first, "tx1", [vertex_op("anya")])
    # «перезапуск»: новое приложение поверх того же файла БД
    second = TestClient(load("second", node_path, monkeypatch, NODE_ID="1", DB_PATH=db).app)
    assert second.get("/tx/tx1").json()["state"] == "prepared"
    assert commit(second, "tx1").json()["state"] == "committed"
    assert second.get("/vertex/anya").status_code == 200