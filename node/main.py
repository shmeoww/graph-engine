"""Узел хранения (storage node): хранит часть графа в SQLite и
предоставляет HTTP API для работы с вершинами."""

import json
import os
import sqlite3
from contextlib import contextmanager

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
    """Создаёт таблицу вершин при первом запуске."""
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


init_db()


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
    return {
        "node": NODE_ID,
        "status": "offline" if state["offline"] else "ok",
        "offline": state["offline"],
        "vertices": count,
        "edges": edge_count,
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