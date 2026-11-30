"""Шардирование: определяет, на каком узле хранится вершина."""


def fnv1a(text: str) -> int:
    """Стабильный 32-битный хэш FNV-1a.

    Встроенный hash() в Python для строк меняется при каждом запуске
    процесса, поэтому для распределения данных он не подходит.
    """
    h = 0x811C9DC5
    for byte in text.encode("utf-8"):
        h ^= byte
        h = (h * 0x01000193) & 0xFFFFFFFF
    return h


def node_index(vertex_id: str, node_count: int) -> int:
    """Номер узла (с нуля), которому принадлежит вершина с данным id."""
    return fnv1a(vertex_id) % node_count