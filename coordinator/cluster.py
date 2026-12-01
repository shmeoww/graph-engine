"""Описание кластера: список узлов и правило размещения вершин."""

import os

from partition import node_index


def nodes() -> list[str]:
    """Адреса узлов из переменной NODES (список через запятую)."""
    raw = os.getenv("NODES", "http://localhost:8001,http://localhost:8002")
    return [url.strip() for url in raw.split(",") if url.strip()]


def owner_index(vertex_id: str) -> int:
    """Номер узла-владельца вершины (с нуля)."""
    return node_index(vertex_id, len(nodes()))


def node_for(vertex_id: str) -> str:
    """Адрес узла, на котором должна лежать вершина."""
    return nodes()[owner_index(vertex_id)]