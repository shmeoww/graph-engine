"""Тесты шардирования: хэш должен быть стабильным и равномерным."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "coordinator"))

from partition import fnv1a, node_index  # noqa: E402


def test_fnv1a_known_values():
    # эталонные значения алгоритма FNV-1a (32 бита)
    assert fnv1a("") == 0x811C9DC5
    assert fnv1a("a") == 0xE40C292C


def test_node_index_is_stable():
    assert node_index("anya", 2) == node_index("anya", 2)


def test_node_index_in_range():
    for i in range(200):
        assert 0 <= node_index(f"v{i}", 3) < 3


def test_distribution_uses_all_nodes():
    counts = [0, 0]
    for i in range(200):
        counts[node_index(f"user-{i}", 2)] += 1
    assert min(counts) > 60