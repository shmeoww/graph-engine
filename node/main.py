"""Узел хранения (storage node): хранит часть графа в SQLite и
предоставляет HTTP API для работы с вершинами."""

import json
import os
import sqlite3
from contextlib import contextmanager
from typing import Annotated, Literal

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

NODE_ID = os.getenv("NODE_ID", "1")
DB_PATH = os.getenv("DB_PATH", f"/data/node{NODE_ID}.db")

# Пути, которые отвечают даже при имитации отказа узла
ALWAYS_AVAILABLE = {"/health", "/admin/mode"}

# Состояние узла в памяти процесса: доступен он или «сломан» для демо
state = {"offline": False}

app = FastAPI(title=f"Storage node {NODE_ID}")


class VertexIn(BaseModel):
    """Входные данные вершины с проверкой корректности."""
    id: str = Field(min_length=1, max_length=100)
    label: str = Field(min_length=1, max_length=50)
    properties: dict = Field(default_factory=dict)


class EdgeIn(BaseModel):
    """Входные данные направленного ребра from_id -> to_id."""
    from_id: str = Field(min_length=1, max_length=100)
    to_id: str = Field(min_length=1, max_length=100)
    type: str = Field(min_length=1, max_length=50)
    properties: dict = Field(default_factory=dict)


class LookupIn(BaseModel):
    """Список идентификаторов вершин для пакетного чтения."""
    ids: list[str] = Field(max_length=1000)


class SearchIn(BaseModel):
    """Условия локального поиска: тип вершины и точные значения свойств."""
    label: str | None = None
    properties: dict = Field(default_factory=dict)


class VertexOp(BaseModel):
    """Операция транзакции: создать вершину."""
    type: Literal["create_vertex"]
    vertex: VertexIn


class EdgeOp(BaseModel):
    """Операция транзакции: создать ребро."""
    type: Literal["create_edge"]
    edge: EdgeIn


Operation = Annotated[VertexOp | EdgeOp, Field(discriminator="type")]


class PrepareIn(BaseModel):
    """Запрос фазы PREPARE: идентификатор транзакции и её операции на этом узле."""
    tx_id: str = Field(min_length=1, max_length=64)
    operations: list[Operation] = Field(min_length=1, max_length=100)


class TxRef(BaseModel):
    """Ссылка на транзакцию для COMMIT и ROLLBACK."""
    tx_id: str = Field(min_length=1, max_length=64)


class ModeIn(BaseModel):
    """Команда включения или выключения имитации отказа."""
    offline: bool


@contextmanager
def get_conn():
    """Открывает соединение с БД и гарантированно закрывает его."""
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
        conn.commit()
    finally:
        conn.close()


def init_db():
    """Создаёт таблицы при первом запуске."""
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    with get_conn() as conn:
        conn.execute(
            """CREATE TABLE IF NOT EXISTS vertices (
                id TEXT PRIMARY KEY,
                label TEXT NOT NULL,
                properties TEXT NOT NULL DEFAULT '{}'
            )"""
        )
        # Ребро хранится на узле исходной вершины (from_id).
        # Вершина to_id может лежать на другом узле, поэтому внешнего ключа нет.
        conn.execute(
            """CREATE TABLE IF NOT EXISTS edges (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                from_id TEXT NOT NULL,
                to_id TEXT NOT NULL,
                type TEXT NOT NULL,
                properties TEXT NOT NULL DEFAULT '{}',
                UNIQUE (from_id, to_id, type)
            )"""
        )
        # Журнал транзакций: prepared, committed или aborted
        conn.execute(
            """CREATE TABLE IF NOT EXISTS tx_log (
                tx_id TEXT PRIMARY KEY,
                state TEXT NOT NULL
            )"""
        )
        # Подготовленные, но ещё не зафиксированные операции
        conn.execute(
            """CREATE TABLE IF NOT EXISTS pending_ops (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                tx_id TEXT NOT NULL,
                op_type TEXT NOT NULL,
                payload TEXT NOT NULL
            )"""
        )
        conn.execute("CREATE INDEX IF NOT EXISTS idx_pending_tx ON pending_ops (tx_id)")


init_db()


def reserved_vertex_ids(conn, exclude_tx: str = "") -> set[str]:
    """Идентификаторы вершин, зарезервированных подготовленными транзакциями."""
    rows = conn.execute(
        "SELECT payload FROM pending_ops WHERE op_type = 'create_vertex' AND tx_id != ?",
        (exclude_tx,),
    ).fetchall()
    return {json.loads(r["payload"])["id"] for r in rows}


def reserved_edge_keys(conn, exclude_tx: str = "") -> set[tuple]:
    """Рёбра (from_id, to_id, type), зарезервированные подготовленными транзакциями."""
    rows = conn.execute(
        "SELECT payload FROM pending_ops WHERE op_type = 'create_edge' AND tx_id != ?",
        (exclude_tx,),
    ).fetchall()
    keys = set()
    for row in rows:
        p = json.loads(row["payload"])
        keys.add((p["from_id"], p["to_id"], p["type"]))
    return keys


@app.middleware("http")
async def simulate_failure(request: Request, call_next):
    """Если включён режим отказа, все запросы, кроме служебных, получают 503."""
    if state["offline"] and request.url.path not in ALWAYS_AVAILABLE:
        return JSONResponse(
            status_code=503,
            content={"detail": f"Node {NODE_ID} is offline (simulated)"},
        )
    return await call_next(request)


@app.get("/health")
def health():
    with get_conn() as conn:
        count = conn.execute("SELECT COUNT(*) FROM vertices").fetchone()[0]
        edge_count = conn.execute("SELECT COUNT(*) FROM edges").fetchone()[0]
        pending_count = conn.execute(
            "SELECT COUNT(*) FROM tx_log WHERE state = 'prepared'"
        ).fetchone()[0]
    return {
        "node": NODE_ID,
        "status": "offline" if state["offline"] else "ok",
        "offline": state["offline"],
        "vertices": count,
        "edges": edge_count,
        "pending_transactions": pending_count,
    }


@app.post("/admin/mode")
def set_mode(mode: ModeIn):
    state["offline"] = mode.offline
    return {"node": NODE_ID, "offline": state["offline"]}


@app.post("/vertex", status_code=201)
def create_vertex(vertex: VertexIn):
    with get_conn() as conn:
        exists = conn.execute(
            "SELECT 1 FROM vertices WHERE id = ?", (vertex.id,)
        ).fetchone()
        if exists:
            raise HTTPException(status_code=409, detail="Vertex already exists")
        if vertex.id in reserved_vertex_ids(conn):
            raise HTTPException(
                status_code=409, detail="Vertex id is reserved by a pending transaction"
            )
        conn.execute(
            "INSERT INTO vertices (id, label, properties) VALUES (?, ?, ?)",
            (vertex.id, vertex.label, json.dumps(vertex.properties, ensure_ascii=False)),
        )
    return {"id": vertex.id, "node": NODE_ID}


@app.get("/vertex/{vertex_id}")
def get_vertex(vertex_id: str):
    with get_conn() as conn:
        row = conn.execute(
            "SELECT id, label, properties FROM vertices WHERE id = ?", (vertex_id,)
        ).fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="Vertex not found")
    return {
        "id": row["id"],
        "label": row["label"],
        "properties": json.loads(row["properties"]),
        "node": NODE_ID,
    }


@app.post("/edge", status_code=201)
def create_edge(edge: EdgeIn):
    """Создаёт ребро. Исходная вершина обязана храниться на этом узле."""
    with get_conn() as conn:
        source = conn.execute(
            "SELECT 1 FROM vertices WHERE id = ?", (edge.from_id,)
        ).fetchone()
        if source is None:
            raise HTTPException(status_code=404, detail="Source vertex not found on this node")
        duplicate = conn.execute(
            "SELECT 1 FROM edges WHERE from_id = ? AND to_id = ? AND type = ?",
            (edge.from_id, edge.to_id, edge.type),
        ).fetchone()
        if duplicate:
            raise HTTPException(status_code=409, detail="Edge already exists")
        if (edge.from_id, edge.to_id, edge.type) in reserved_edge_keys(conn):
            raise HTTPException(
                status_code=409, detail="Edge is reserved by a pending transaction"
            )
        conn.execute(
            "INSERT INTO edges (from_id, to_id, type, properties) VALUES (?, ?, ?, ?)",
            (edge.from_id, edge.to_id, edge.type,
             json.dumps(edge.properties, ensure_ascii=False)),
        )
    return {"from_id": edge.from_id, "to_id": edge.to_id, "type": edge.type, "node": NODE_ID}


@app.get("/vertex/{vertex_id}/neighbors")
def get_neighbors(vertex_id: str, type: str | None = None):
    """Возвращает исходящие рёбра вершины, при необходимости только заданного типа."""
    with get_conn() as conn:
        exists = conn.execute(
            "SELECT 1 FROM vertices WHERE id = ?", (vertex_id,)
        ).fetchone()
        if exists is None:
            raise HTTPException(status_code=404, detail="Vertex not found")
        if type is None:
            rows = conn.execute(
                "SELECT to_id, type, properties FROM edges WHERE from_id = ? ORDER BY id",
                (vertex_id,),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT to_id, type, properties FROM edges "
                "WHERE from_id = ? AND type = ? ORDER BY id",
                (vertex_id, type),
            ).fetchall()
    return {
        "vertex": vertex_id,
        "node": NODE_ID,
        "edges": [
            {"to_id": r["to_id"], "type": r["type"], "properties": json.loads(r["properties"])}
            for r in rows
        ],
    }


def vertex_to_dict(row) -> dict:
    """Превращает строку таблицы vertices в словарь для ответа."""
    return {
        "id": row["id"],
        "label": row["label"],
        "properties": json.loads(row["properties"]),
        "node": NODE_ID,
    }


@app.post("/vertices/lookup")
def lookup_vertices(body: LookupIn):
    """Пакетное чтение вершин по списку id. Отсутствующие id пропускаются."""
    if not body.ids:
        return {"node": NODE_ID, "vertices": []}
    placeholders = ",".join("?" * len(body.ids))
    with get_conn() as conn:
        rows = conn.execute(
            f"SELECT id, label, properties FROM vertices WHERE id IN ({placeholders})",
            body.ids,
        ).fetchall()
    return {"node": NODE_ID, "vertices": [vertex_to_dict(r) for r in rows]}


@app.post("/search")
def search_vertices(body: SearchIn):
    """Локальный поиск по типу и свойствам (все условия должны совпасть)."""
    with get_conn() as conn:
        if body.label is None:
            rows = conn.execute(
                "SELECT id, label, properties FROM vertices ORDER BY id"
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT id, label, properties FROM vertices WHERE label = ? ORDER BY id",
                (body.label,),
            ).fetchall()
    vertices = [vertex_to_dict(r) for r in rows]
    matched = [
        v for v in vertices
        if all(v["properties"].get(k) == val for k, val in body.properties.items())
    ]
    return {"node": NODE_ID, "vertices": matched}


def validate_operations(conn, tx_id: str, operations) -> str | None:
    """Проверяет операции транзакции на этом узле.

    Возвращает причину отказа или None, если узел готов зафиксировать операции.
    Учитываются уже сохранённые данные, резервы других транзакций
    и вершины, созданные ранее в этой же транзакции.
    """
    reserved_vertices = reserved_vertex_ids(conn, exclude_tx=tx_id)
    reserved_edges = reserved_edge_keys(conn, exclude_tx=tx_id)
    new_vertices: set[str] = set()
    new_edges: set[tuple] = set()

    for op in operations:
        if isinstance(op, VertexOp):
            vertex_id = op.vertex.id
            stored = conn.execute("SELECT 1 FROM vertices WHERE id = ?", (vertex_id,)).fetchone()
            if stored is not None:
                return f"Vertex '{vertex_id}' already exists"
            if vertex_id in reserved_vertices:
                return f"Vertex '{vertex_id}' is reserved by another transaction"
            if vertex_id in new_vertices:
                return f"Vertex '{vertex_id}' is duplicated in the transaction"
            new_vertices.add(vertex_id)
        else:
            edge = op.edge
            source_stored = conn.execute(
                "SELECT 1 FROM vertices WHERE id = ?", (edge.from_id,)
            ).fetchone()
            if source_stored is None and edge.from_id not in new_vertices:
                return f"Source vertex '{edge.from_id}' not found on this node"
            key = (edge.from_id, edge.to_id, edge.type)
            stored_edge = conn.execute(
                "SELECT 1 FROM edges WHERE from_id = ? AND to_id = ? AND type = ?", key
            ).fetchone()
            if stored_edge is not None or key in reserved_edges or key in new_edges:
                return f"Edge '{edge.from_id}-[{edge.type}]->{edge.to_id}' already exists or is reserved"
            new_edges.add(key)
    return None


@app.post("/tx/prepare")
def tx_prepare(body: PrepareIn):
    """Фаза PREPARE: проверить операции, сохранить их в pending и проголосовать."""
    with get_conn() as conn:
        # блокируем запись сразу, чтобы проверка и сохранение были неделимы
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("SELECT state FROM tx_log WHERE tx_id = ?", (body.tx_id,)).fetchone()
        if row is not None:
            if row["state"] == "prepared":
                return {"node": NODE_ID, "tx_id": body.tx_id, "vote": "YES"}
            return {"node": NODE_ID, "tx_id": body.tx_id, "vote": "NO",
                    "reason": f"Transaction already {row['state']}"}

        reason = validate_operations(conn, body.tx_id, body.operations)
        if reason is not None:
            return {"node": NODE_ID, "tx_id": body.tx_id, "vote": "NO", "reason": reason}

        for op in body.operations:
            payload = op.vertex.model_dump() if isinstance(op, VertexOp) else op.edge.model_dump()
            conn.execute(
                "INSERT INTO pending_ops (tx_id, op_type, payload) VALUES (?, ?, ?)",
                (body.tx_id, op.type, json.dumps(payload, ensure_ascii=False)),
            )
        conn.execute("INSERT INTO tx_log (tx_id, state) VALUES (?, 'prepared')", (body.tx_id,))
    return {"node": NODE_ID, "tx_id": body.tx_id, "vote": "YES"}


@app.post("/tx/commit")
def tx_commit(body: TxRef):
    """Фаза COMMIT: атомарно перенести pending-операции в основные таблицы."""
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("SELECT state FROM tx_log WHERE tx_id = ?", (body.tx_id,)).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail="Unknown transaction")
        if row["state"] == "committed":
            # повторный COMMIT безопасен
            return {"node": NODE_ID, "tx_id": body.tx_id, "state": "committed", "applied": 0}
        if row["state"] == "aborted":
            raise HTTPException(status_code=409, detail="Transaction was aborted")

        operations = conn.execute(
            "SELECT op_type, payload FROM pending_ops WHERE tx_id = ? ORDER BY id",
            (body.tx_id,),
        ).fetchall()
        try:
            for op in operations:
                p = json.loads(op["payload"])
                if op["op_type"] == "create_vertex":
                    conn.execute(
                        "INSERT INTO vertices (id, label, properties) VALUES (?, ?, ?)",
                        (p["id"], p["label"], json.dumps(p["properties"], ensure_ascii=False)),
                    )
                else:
                    conn.execute(
                        "INSERT INTO edges (from_id, to_id, type, properties) VALUES (?, ?, ?, ?)",
                        (p["from_id"], p["to_id"], p["type"],
                         json.dumps(p["properties"], ensure_ascii=False)),
                    )
        except sqlite3.IntegrityError as exc:
            # исключение отменяет всю локальную транзакцию SQLite: данные не меняются
            raise HTTPException(status_code=500, detail=f"Commit failed: {exc}")
        conn.execute("DELETE FROM pending_ops WHERE tx_id = ?", (body.tx_id,))
        conn.execute("UPDATE tx_log SET state = 'committed' WHERE tx_id = ?", (body.tx_id,))
    return {"node": NODE_ID, "tx_id": body.tx_id, "state": "committed", "applied": len(operations)}


@app.post("/tx/rollback")
def tx_rollback(body: TxRef):
    """Откат: удалить pending-операции. Повторный вызов безопасен."""
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("SELECT state FROM tx_log WHERE tx_id = ?", (body.tx_id,)).fetchone()
        if row is not None and row["state"] == "committed":
            raise HTTPException(status_code=409, detail="Transaction already committed")
        conn.execute("DELETE FROM pending_ops WHERE tx_id = ?", (body.tx_id,))
        if row is None:
            # запоминаем отмену, чтобы опоздавший PREPARE не прошёл
            conn.execute("INSERT INTO tx_log (tx_id, state) VALUES (?, 'aborted')", (body.tx_id,))
        else:
            conn.execute("UPDATE tx_log SET state = 'aborted' WHERE tx_id = ?", (body.tx_id,))
    return {"node": NODE_ID, "tx_id": body.tx_id, "state": "aborted"}


@app.get("/tx/{tx_id}")
def tx_state(tx_id: str):
    """Состояние транзакции на этом узле."""
    with get_conn() as conn:
        row = conn.execute("SELECT state FROM tx_log WHERE tx_id = ?", (tx_id,)).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail="Unknown transaction")
        pending = conn.execute(
            "SELECT COUNT(*) FROM pending_ops WHERE tx_id = ?", (tx_id,)
        ).fetchone()[0]
    return {"node": NODE_ID, "tx_id": tx_id, "state": row["state"], "pending_operations": pending}

@app.get("/snapshot")
def snapshot():
    """Все зафиксированные вершины и рёбра узла (для визуализации в интерфейсе)"""
    with get_conn() as conn:
        vertex_rows = conn.execute(
            "SELECT id, label, properties FROM vertices ORDER BY id"
        ).fetchall()
        edge_rows = conn.execute(
            "SELECT from_id, to_id, type, properties FROM edges ORDER BY id"
        ).fetchall()
    return {
        "node": NODE_ID,
        "vertices": [vertex_to_dict(r) for r in vertex_rows],
        "edges": [
            {"from_id": r["from_id"], "to_id": r["to_id"], "type": r["type"],
             "properties": json.loads(r["properties"])}
            for r in edge_rows
        ],
    }

@app.post("/admin/clear")
def clear_all():
    """Удаляет все данные узла (для сброса демо). В режиме отказа недоступно."""
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        for table in ("pending_ops", "tx_log", "edges", "vertices"):
            conn.execute(f"DELETE FROM {table}")
    return {"node": NODE_ID, "cleared": True}