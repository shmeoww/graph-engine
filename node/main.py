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
    return {
        "node": NODE_ID,
        "status": "offline" if state["offline"] else "ok",
        "offline": state["offline"],
        "vertices": count,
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