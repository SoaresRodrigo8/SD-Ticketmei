"""
Infraestrutura de testes do Inventory.

- Os testes da API (test_main.py) correm duas vezes: com a base de dados SQLite e com o Raft (uma réplica
  sozinha, que é a sua própria maioria). O contrato é o mesmo nos dois modos.
- Disco: cada teste usa uma pasta temporária. No arranque o serviço carrega o stock inicial de
  data/stock.json, como em produção.
- Os testes preparam o stock que precisam pela própria API (POST /inventory/stock), como o k6 faz.
"""

import socket
import time
import uuid
from contextlib import contextmanager

import pytest
from fastapi.testclient import TestClient

import main
import raft


def free_addresses(count: int) -> list[str]:
    sockets = [socket.create_server(("127.0.0.1", 0)) for _ in range(count)]
    addresses = [f"127.0.0.1:{s.getsockname()[1]}" for s in sockets]
    for s in sockets:
        s.close()
    return addresses


def wait_until(condition, timeout: float = 10.0):
    """Espera que a condição devolva um valor verdadeiro, e devolve-o."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = condition()
        if value:
            return value
        time.sleep(0.02)
    raise AssertionError(f"a condição não se verificou em {timeout} s")


@pytest.fixture(params=["sqlite", "raft"])
def start_service(request, monkeypatch, tmp_path):
    """Função que arranca o serviço. Chamada outra vez no mesmo teste, é um reinício com o mesmo disco."""
    monkeypatch.setattr(main, "INVENTORY_DB_PATH", tmp_path / "inventory.db")
    if request.param == "raft":
        nodes = free_addresses(1)
        monkeypatch.setattr(main, "RAFT_NODE", nodes[0])
        monkeypatch.setattr(main, "RAFT_NODES", nodes)
        monkeypatch.setattr(raft, "ELECTION_SECONDS", (0.16, 0.2))  # sem adversários, não vale a pena esperar

    @contextmanager
    def start():
        with TestClient(main.app) as client:
            wait_until(lambda: client.get("/ready").status_code == 200)
            yield client

    return start


@pytest.fixture
def client(start_service):
    with start_service() as c:
        yield c


def reserve_request(**overrides) -> dict:
    """Um pedido POST /inventory/reserve tal como o Order o envia (order/saga.py)."""
    request = {"order_id": str(uuid.uuid4()), "event_id": "evt-101", "quantity": 2}
    request.update(overrides)
    return request
