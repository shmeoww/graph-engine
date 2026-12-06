"""Журнал транзакций координатора на диске (write-ahead log для 2PC).

Координатор записывает в журнал две вещи:
    1. перед PREPARE  - участников и операции транзакции (состояние preparing);
    2. перед рассылкой решения - само решение COMMIT или ABORT.
Запись решения - точка невозврата: после неё решение окончательно,
даже если процесс координатора упадёт.

При запуске координатор читает незавершённые записи и доводит транзакции
до конца (см. TransactionManager.recover):
    - решения нет      -> ROLLBACK всем участникам (отмена по умолчанию);
    - решение есть     -> повторная рассылка решения неподтвердившим узлам.

Путь к файлу задаётся переменной TXLOG_PATH. По умолчанию журнал хранится
в памяти (:memory:) - так работают тесты, которым восстановление не нужно.
"""

import json
import os
import sqlite3
import threading
import time

FINAL_STATES = ("committed", "aborted")


class Journal:
    def __init__(self, path: str | None = None):
        self.path = path or os.environ.get("TXLOG_PATH", ":memory:")
        # одно соединение на процесс; запись короткая, поэтому достаточно блокировки
        self._conn = sqlite3.connect(self.path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._lock = threading.Lock()
        with self._lock, self._conn:
            self._conn.execute(
                """CREATE TABLE IF NOT EXISTS tx_journal (
                       tx_id        TEXT PRIMARY KEY,
                       state        TEXT NOT NULL,
                       decision     TEXT,
                       reason       TEXT,
                       participants TEXT NOT NULL,  -- JSON: адреса узлов-участников
                       unresolved   TEXT NOT NULL,  -- JSON: узлы без подтверждения решения
                       operations   TEXT NOT NULL,  -- JSON: операции транзакции
                       updated_at   REAL NOT NULL
                   )"""
            )

    def _write(self, sql: str, params: tuple):
        # «with self._conn» фиксирует транзакцию SQLite: запись попадает на диск
        with self._lock, self._conn:
            self._conn.execute(sql, params)

    def record_prepare(self, tx_id: str, participants: list[str], operations: list[dict]):
        """Шаг 1: участники и операции записываются до рассылки PREPARE."""
        self._write(
            "INSERT OR REPLACE INTO tx_journal VALUES (?, 'preparing', NULL, NULL, ?, ?, ?, ?)",
            (tx_id, json.dumps(participants), json.dumps(participants),
             json.dumps(operations, ensure_ascii=False), time.time()),
        )

    def record_decision(self, tx_id: str, decision: str, reason: str | None):
        """Шаг 2: решение записывается до рассылки COMMIT или ROLLBACK."""
        self._write(
            "UPDATE tx_journal SET decision = ?, reason = ?, state = 'deciding', updated_at = ? "
            "WHERE tx_id = ?",
            (decision, reason, time.time(), tx_id),
        )

    def record_outcome(self, tx_id: str, state: str, unresolved: list[str]):
        """Итог рассылки: какие узлы ещё не подтвердили решение."""
        self._write(
            "UPDATE tx_journal SET state = ?, unresolved = ?, updated_at = ? WHERE tx_id = ?",
            (state, json.dumps(unresolved), time.time(), tx_id),
        )

    def unfinished(self) -> list[dict]:
        """Транзакции, которые нужно довести до конца после перезапуска."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM tx_journal WHERE state NOT IN (?, ?) OR unresolved != '[]' "
                "ORDER BY updated_at", FINAL_STATES,
            ).fetchall()
        return [
            {
                "tx_id": r["tx_id"], "state": r["state"], "decision": r["decision"],
                "reason": r["reason"], "participants": json.loads(r["participants"]),
                "unresolved": json.loads(r["unresolved"]), "operations": json.loads(r["operations"]),
            }
            for r in rows
        ]

    def clear(self):
        """Очищает журнал (используется при сбросе демо)."""
        self._write("DELETE FROM tx_journal", ())
