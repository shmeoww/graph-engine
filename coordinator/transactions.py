"""Менеджер распределённых транзакций: двухфазная фиксация (2PC).

Жизненный цикл транзакции:
    begin -> добавление операций (CREATE) -> commit или rollback

COMMIT выполняется в две фазы:
    1. PREPARE  - каждый узел-участник проверяет свои операции, сохраняет их
                  в pending и голосует YES или NO;
    2. решение  - если все ответили YES, координатор рассылает COMMIT,
                  иначе (NO, таймаут, недоступный узел) рассылает ROLLBACK.

Состояния: active, preparing, committed, aborted, in_doubt.
in_doubt: решение COMMIT принято, но не все узлы подтвердили его применение;
транзакцию можно довести до конца повторной отправкой (retry), потому что
операции узлов идемпотентны.

Журнал на диске (txlog.py): перед PREPARE записываются участники, перед
рассылкой - решение. После перезапуска координатор по журналу доводит
незавершённые транзакции до конца (recover).
"""

import asyncio
import os
import time
import uuid
from dataclasses import dataclass, field

from fastapi import HTTPException

import cluster
import node_client
import query_parser
import txlog
from executor import Trace, fetch_vertices
from query_parser import CreateEdge, CreateVertex

MAX_OPERATIONS = 100
MAX_STORED = 200
CRASH_POINTS = ("after_prepare", "after_decision")


def exit_process(point: str):
    """Имитация внезапного падения координатора: процесс завершается сразу,
    без обработки исключений и без ответа клиенту."""
    os._exit(1)


def node_label(url: str) -> str:
    """Читаемое имя узла для журнала: node 1, node 2."""
    return f"node {cluster.nodes().index(url) + 1}"


def owner_of(operation: dict) -> str:
    """Узел-участник операции: владелец создаваемой вершины или исходной вершины ребра."""
    if operation["type"] == "create_vertex":
        return cluster.node_for(operation["vertex"]["id"])
    return cluster.node_for(operation["edge"]["from_id"])


@dataclass
class Transaction:
    id: str
    state: str = "active"
    operations: list[dict] = field(default_factory=list)
    events: list[dict] = field(default_factory=list)
    decision: str | None = None
    reason: str | None = None
    unresolved: list[str] = field(default_factory=list)
    started: float = field(default_factory=time.perf_counter)

    def log(self, event: str, node: str | None = None, detail: str | None = None):
        """Добавляет запись в журнал транзакции."""
        entry = {"at_ms": round((time.perf_counter() - self.started) * 1000, 1), "event": event}
        if node:
            entry["node"] = node
        if detail:
            entry["detail"] = detail
        self.events.append(entry)

    def view(self) -> dict:
        return {
            "tx_id": self.id,
            "state": self.state,
            "decision": self.decision,
            "reason": self.reason,
            "operations": self.operations,
            "unresolved": [node_label(url) for url in self.unresolved],
            "events": self.events,
        }

    def summary(self) -> dict:
        return {
            "tx_id": self.id,
            "state": self.state,
            "operations": len(self.operations),
            "reason": self.reason,
        }


class TransactionManager:
    """Выполняет протокол 2PC; транзакции хранятся в памяти,
    а участники и решения дублируются в журнале на диске."""

    def __init__(self, journal: txlog.Journal | None = None):
        self._transactions: dict[str, Transaction] = {}
        self.journal = journal or txlog.Journal()
        # точка имитации отказа (для демонстрации восстановления), срабатывает один раз
        self.crash_point: str | None = None
        self.crash_hook = exit_process

    # ---- работа с набором транзакций ----

    def begin(self) -> Transaction:
        tx = Transaction(id=f"tx-{uuid.uuid4().hex[:8]}")
        tx.log("BEGIN")
        self._transactions[tx.id] = tx
        self._trim()
        return tx

    def _trim(self):
        """Удаляет самые старые завершённые транзакции, если их накопилось много."""
        while len(self._transactions) > MAX_STORED:
            for tx_id, tx in self._transactions.items():
                if tx.state in ("committed", "aborted") and not tx.unresolved:
                    del self._transactions[tx_id]
                    break
            else:
                return

    def clear(self):
        """Забывает все транзакции и очищает журнал (используется при сбросе демо)."""
        self._transactions.clear()
        self.journal.clear()

    def get(self, tx_id: str) -> Transaction:
        tx = self._transactions.get(tx_id)
        if tx is None:
            raise HTTPException(status_code=404, detail="Unknown transaction")
        return tx

    def list_recent(self, limit: int = 50) -> list[dict]:
        recent = list(self._transactions.values())[-limit:]
        return [tx.summary() for tx in reversed(recent)]

    # ---- наполнение транзакции ----

    def add_query(self, tx_id: str, text: str) -> Transaction:
        """Добавляет в транзакцию операцию из запроса CREATE."""
        tx = self.get(tx_id)
        if tx.state != "active":
            raise HTTPException(status_code=409, detail=f"Transaction is {tx.state}")
        try:
            query = query_parser.parse(text)
        except query_parser.QuerySyntaxError as exc:
            raise HTTPException(status_code=422, detail=str(exc))

        if isinstance(query, CreateVertex):
            operation = {"type": "create_vertex", "vertex": {
                "id": query.id, "label": query.label, "properties": query.properties}}
        elif isinstance(query, CreateEdge):
            operation = {"type": "create_edge", "edge": {
                "from_id": query.from_id, "to_id": query.to_id,
                "type": query.type, "properties": {}}}
        else:
            raise HTTPException(
                status_code=422, detail="Only CREATE statements can be added to a transaction"
            )
        if len(tx.operations) >= MAX_OPERATIONS:
            raise HTTPException(status_code=422, detail="Too many operations in a transaction")

        tx.operations.append(operation)
        tx.log("ADD", detail=text.strip())
        return tx

    # ---- завершение транзакции ----

    async def rollback(self, tx_id: str) -> Transaction:
        """Откат до COMMIT: узлам ничего не отправлялось, достаточно забыть операции."""
        tx = self.get(tx_id)
        if tx.state == "aborted":
            return tx
        if tx.state != "active":
            raise HTTPException(status_code=409, detail=f"Transaction is {tx.state}")
        tx.decision = "abort"
        tx.reason = "Rolled back by client"
        tx.state = "aborted"
        tx.log("ROLLBACK", detail="no data was sent to nodes")
        tx.log("RESULT", detail="aborted")
        return tx

    async def commit(self, tx_id: str) -> Transaction:
        """Выполняет двухфазную фиксацию транзакции."""
        tx = self.get(tx_id)
        if tx.state in ("committed", "aborted"):
            return tx  # повторный вызов безопасен
        if tx.state != "active":
            raise HTTPException(status_code=409, detail=f"Transaction is {tx.state}")
        if not tx.operations:
            raise HTTPException(status_code=422, detail="Transaction has no operations")

        tx.state = "preparing"
        tx.log("COMMIT REQUESTED", detail=f"{len(tx.operations)} operation(s)")

        # проверка, которую узлы сделать не могут: цели рёбер на других узлах
        problem = await self._check_targets(tx)
        if problem is not None:
            tx.decision, tx.reason, tx.state = "abort", problem, "aborted"
            tx.log("DECISION", detail="ABORT (before PREPARE)")
            tx.log("RESULT", detail="aborted")
            return tx

        participants: dict[str, list[dict]] = {}
        for operation in tx.operations:
            participants.setdefault(owner_of(operation), []).append(operation)

        # участники записываются в журнал до PREPARE: после падения координатор
        # будет знать, каким узлам отправить решение
        self.journal.record_prepare(tx.id, list(participants), tx.operations)

        # фаза 1: PREPARE на всех участниках параллельно
        votes = await asyncio.gather(
            *[self._prepare(tx, url, ops) for url, ops in participants.items()]
        )
        self._maybe_crash("after_prepare")

        # фаза 2: решение и его рассылка
        refused = [(url, vote, reason) for url, vote, reason in votes if vote != "YES"]
        if refused:
            url, vote, reason = refused[0]
            tx.decision = "abort"
            tx.reason = f"{node_label(url)}: {reason}"
        else:
            tx.decision = "commit"
        # точка невозврата: решение попадает на диск раньше, чем на узлы
        self.journal.record_decision(tx.id, tx.decision, tx.reason)
        tx.log("DECISION", detail=tx.decision.upper())
        self._maybe_crash("after_decision")
        await self._send_decision(tx, list(participants))
        return tx

    async def retry(self, tx_id: str) -> Transaction:
        """Повторно отправляет решение узлам, которые его не подтвердили."""
        tx = self.get(tx_id)
        if not tx.unresolved:
            raise HTTPException(status_code=409, detail="Nothing to retry")
        action = "COMMIT" if tx.decision == "commit" else "ROLLBACK"
        tx.log("RETRY", detail=f"{action} to {len(tx.unresolved)} node(s)")
        await self._send_decision(tx, list(tx.unresolved))
        return tx

    # ---- восстановление после перезапуска координатора ----

    async def recover(self) -> int:
        """Доводит до конца транзакции, незавершённые в журнале.

        Решения нет  -> ни один узел не мог получить COMMIT, поэтому решение
                        ABORT (отмена по умолчанию) и ROLLBACK всем участникам.
        Решение есть -> оно окончательно и досылается неподтвердившим узлам.
        Возвращает число восстановленных транзакций.
        """
        records = self.journal.unfinished()
        for rec in records:
            tx = Transaction(id=rec["tx_id"], operations=rec["operations"],
                             decision=rec["decision"], reason=rec["reason"])
            tx.log("RECOVERY", detail=f"restored from journal (state was {rec['state']})")
            if tx.decision is None:
                tx.decision, tx.reason = "abort", "Coordinator restarted before decision"
                self.journal.record_decision(tx.id, tx.decision, tx.reason)
                tx.log("DECISION", detail="ABORT (no decision in journal)")
                targets = rec["participants"]
            else:
                tx.log("DECISION", detail=f"{tx.decision.upper()} (from journal)")
                targets = rec["unresolved"]
            self._transactions[tx.id] = tx
            await self._send_decision(tx, targets)
        return len(records)

    async def recover_in_background(self, attempts: int = 10, delay: float = 2.0):
        """Восстановление при старте. Узлы могут подняться позже координатора,
        поэтому недоставленные решения повторяются несколько раз."""
        await self.recover()
        for _ in range(attempts):
            waiting = [tx for tx in self._transactions.values() if tx.unresolved]
            if not waiting:
                return
            await asyncio.sleep(delay)
            for tx in waiting:
                await self.retry(tx.id)

    def _maybe_crash(self, point: str):
        """Срабатывает установленная точка отказа (одноразово)."""
        if self.crash_point == point:
            self.crash_point = None
            self.crash_hook(point)

    # ---- внутренние шаги протокола ----

    async def _check_targets(self, tx: Transaction) -> str | None:
        """Проверяет, что вершины, на которые ссылаются рёбра, существуют."""
        created = {op["vertex"]["id"] for op in tx.operations if op["type"] == "create_vertex"}
        needed = {op["edge"]["to_id"] for op in tx.operations if op["type"] == "create_edge"} - created
        if not needed:
            return None
        try:
            found = await fetch_vertices(sorted(needed), Trace())
        except node_client.NodeUnavailable as exc:
            return f"Cannot verify target vertices: {exc}"
        tx.log("VALIDATE", detail=f"{len(needed)} target vertex(es) checked")
        missing = sorted(needed - found.keys())
        return f"Target vertex '{missing[0]}' not found" if missing else None

    async def _prepare(self, tx: Transaction, url: str, operations: list[dict]):
        """Фаза PREPARE на одном узле. Возвращает (url, голос, причина)."""
        try:
            response = await node_client.call(
                "POST", url, "/tx/prepare", json={"tx_id": tx.id, "operations": operations}
            )
            vote, reason = response["vote"], response.get("reason")
        except node_client.NodeUnavailable:
            vote, reason = "UNREACHABLE", "node unavailable or timed out"
        except HTTPException as exc:
            vote, reason = "NO", str(exc.detail)
        tx.log("PREPARE", node_label(url), vote + (f": {reason}" if reason else ""))
        return url, vote, reason

    async def _send_decision(self, tx: Transaction, urls: list[str]):
        """Рассылает COMMIT или ROLLBACK и запоминает узлы без подтверждения."""
        path = "/tx/commit" if tx.decision == "commit" else "/tx/rollback"
        action = "COMMIT" if tx.decision == "commit" else "ROLLBACK"

        async def send(url: str):
            try:
                await node_client.call("POST", url, path, json={"tx_id": tx.id})
                tx.log(action, node_label(url), "done")
                return None
            except node_client.NodeUnavailable:
                tx.log(action, node_label(url), "node unavailable")
                return url
            except HTTPException as exc:
                tx.log(action, node_label(url), f"error: {exc.detail}")
                return url

        results = await asyncio.gather(*[send(url) for url in urls])
        tx.unresolved = [url for url in results if url is not None]

        if tx.decision == "commit":
            tx.state = "in_doubt" if tx.unresolved else "committed"
        else:
            # решение об отмене окончательно: узлы, не получившие ROLLBACK,
            # очищаются повторной отправкой, а применить данные уже не смогут
            tx.state = "aborted"
        self.journal.record_outcome(tx.id, tx.state, tx.unresolved)
        tx.log("RESULT", detail=tx.state)