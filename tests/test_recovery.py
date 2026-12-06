"""Восстановление координатора по журналу транзакций.

Падение координатора имитируется так: в точке отказа вызывается исключение
(вместо завершения процесса), а «перезапуск» - это новый менеджер транзакций,
открывший тот же файл журнала. Узлы при этом продолжают работать.
"""

import asyncio

import httpx
import pytest
from fastapi.testclient import TestClient

import node_client
import transactions as tm
import txlog
from helpers import ROOT, RoutingTransport, id_for_node, load


class Crash(Exception):
    """Имитация внезапного падения координатора."""


def crash(point):
    raise Crash(point)


@pytest.fixture
def env(tmp_path, monkeypatch):
    """Два узла, путь к журналу и функции для проверки состояния узлов."""
    nodes = [load(f"rn{i}", ROOT / "node" / "main.py", monkeypatch,
                  NODE_ID=str(i), DB_PATH=str(tmp_path / f"n{i}.db")) for i in (1, 2)]
    monkeypatch.setenv("NODES", "http://node1:8000,http://node2:8000")
    node_client.client = httpx.AsyncClient(
        transport=RoutingTransport({"node1": nodes[0].app, "node2": nodes[1].app}))
    clients = [TestClient(n.app) for n in nodes]

    def pending():
        return [c.get("/health").json()["pending_transactions"] for c in clients]

    def exists(index, vertex_id):
        return clients[index].get(f"/vertex/{vertex_id}").status_code == 200

    def set_offline(index, offline):
        clients[index].post("/admin/mode", json={"offline": offline})

    return {"journal": str(tmp_path / "coordinator.db"), "pending": pending,
            "exists": exists, "set_offline": set_offline}


def manager(env):
    """Новый «процесс» координатора с журналом на диске."""
    m = tm.TransactionManager(txlog.Journal(env["journal"]))
    m.crash_hook = crash
    return m


def cross_node_tx(m):
    """Транзакция: вершина на узле 1, вершина на узле 2 и ребро между ними."""
    a, b = id_for_node(0, "r"), id_for_node(1, "r")
    tx = m.begin()
    m.add_query(tx.id, f"CREATE ({a}:Person)")
    m.add_query(tx.id, f"CREATE ({b}:Person)")
    m.add_query(tx.id, f"CREATE ({a})-[:FRIEND]->({b})")
    return tx.id, a, b


def run(coro):
    return asyncio.run(coro)


def test_finished_transaction_leaves_nothing_to_recover(env):
    m = manager(env)
    tx_id, a, b = cross_node_tx(m)
    assert run(m.commit(tx_id)).state == "committed"
    assert txlog.Journal(env["journal"]).unfinished() == []
    assert run(manager(env).recover()) == 0


def test_crash_before_decision_aborts_after_restart(env):
    m = manager(env)
    m.crash_point = "after_prepare"
    tx_id, a, b = cross_node_tx(m)
    with pytest.raises(Crash):
        run(m.commit(tx_id))
    # оба узла проголосовали YES и держат операции, решения нет
    assert env["pending"]() == [1, 1]

    restarted = manager(env)
    assert run(restarted.recover()) == 1
    tx = restarted.get(tx_id)
    assert tx.state == "aborted" and tx.reason == "Coordinator restarted before decision"
    assert env["pending"]() == [0, 0]
    assert not env["exists"](0, a) and not env["exists"](1, b)
    # идентификаторы освобождены: вершину можно создать заново
    tx2 = restarted.begin()
    restarted.add_query(tx2.id, f"CREATE ({a}:Person)")
    assert run(restarted.commit(tx2.id)).state == "committed"


def test_crash_after_decision_commits_after_restart(env):
    m = manager(env)
    m.crash_point = "after_decision"
    tx_id, a, b = cross_node_tx(m)
    with pytest.raises(Crash):
        run(m.commit(tx_id))
    # решение COMMIT уже на диске, но узлы его не получили
    assert env["pending"]() == [1, 1]
    assert not env["exists"](0, a)

    restarted = manager(env)
    run(restarted.recover())
    tx = restarted.get(tx_id)
    assert tx.state == "committed" and tx.unresolved == []
    assert env["exists"](0, a) and env["exists"](1, b)
    assert env["pending"]() == [0, 0]


def test_in_doubt_transaction_is_finished_after_restart(env):
    m = manager(env)
    tx_id, a, b = cross_node_tx(m)
    m.crash_point = "after_decision"
    with pytest.raises(Crash):
        run(m.commit(tx_id))
    # при перезапуске узел 2 ещё недоступен: COMMIT доходит только до узла 1
    env["set_offline"](1, True)
    restarted = manager(env)
    run(restarted.recover())
    assert restarted.get(tx_id).state == "in_doubt"
    assert env["exists"](0, a) and env["pending"]() == [0, 1]

    # ещё один перезапуск после восстановления узла 2 доводит транзакцию до конца
    env["set_offline"](1, False)
    again = manager(env)
    run(again.recover())
    assert again.get(tx_id).state == "committed"
    assert env["exists"](1, b) and env["pending"]() == [0, 0]


def test_undelivered_rollback_is_resent_after_restart(env):
    env["set_offline"](1, True)
    m = manager(env)
    tx_id, a, _ = cross_node_tx(m)
    tx = run(m.commit(tx_id))
    assert tx.state == "aborted" and tx.unresolved  # узлу 2 ROLLBACK не доставлен

    env["set_offline"](1, False)
    restarted = manager(env)
    assert run(restarted.recover()) == 1
    assert restarted.get(tx_id).unresolved == []
    assert env["pending"]() == [0, 0] and not env["exists"](0, a)


def test_background_recovery_waits_for_node(env, monkeypatch):
    m = manager(env)
    m.crash_point = "after_decision"
    tx_id, a, b = cross_node_tx(m)
    with pytest.raises(Crash):
        run(m.commit(tx_id))
    env["set_offline"](1, True)
    restarted = manager(env)

    async def scenario():
        task = asyncio.create_task(restarted.recover_in_background(attempts=5, delay=0.05))
        await asyncio.sleep(0.08)
        env["set_offline"](1, False)  # узел поднялся позже координатора
        await task

    run(scenario())
    assert restarted.get(tx_id).state == "committed"
    assert env["exists"](1, b)


def test_crash_point_endpoint_validates_input(cluster):
    client, _ = cluster
    assert client.post("/admin/crash-point", json={"point": "after_decision"}).json() == {
        "crash_point": "after_decision"}
    assert client.post("/admin/crash-point", json={"point": None}).status_code == 200
    assert client.post("/admin/crash-point", json={"point": "nowhere"}).status_code == 422


def test_demo_reset_clears_journal(env, monkeypatch):
    coordinator = load("coord_journal", ROOT / "coordinator" / "main.py", monkeypatch,
                       TXLOG_PATH=env["journal"])
    coordinator.transactions.journal.record_prepare("tx-old", ["http://node1:8000"], [])
    assert TestClient(coordinator.app).post("/demo/reset").status_code == 200
    assert coordinator.transactions.journal.unfinished() == []
