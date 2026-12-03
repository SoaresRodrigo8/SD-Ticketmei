"""
Testes do Raft (raft.py): três réplicas verdadeiras no mesmo processo, ligadas por TCP no 127.0.0.1.
"Matar" uma réplica é fechá-la (as ligações TCP caem, como quando o pod desaparece); o disco dela fica.
"""

import asyncio
import socket
import time

import pytest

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


class Cluster:
    def __init__(self, folder, size: int = 3):
        self.folder = folder
        self.addresses = free_addresses(size)
        self.running: dict[str, raft.ReplicatedDatabase] = {}
        for address in self.addresses:
            self.start(address)

    def start(self, address: str) -> raft.ReplicatedDatabase:
        folder = self.folder / address.replace(":", "-")
        folder.mkdir(exist_ok=True)
        self.running[address] = raft.ReplicatedDatabase(
            address, self.addresses, folder, main.COMMANDS, main.open_memory_database)
        return self.running[address]

    def stop(self, address: str) -> None:
        self.running.pop(address).close()

    def close(self) -> None:
        for address in list(self.running):
            self.stop(address)

    def leader(self) -> str:
        """Espera por um líder reconhecido por todas as réplicas a correr, e devolve o endereço dele."""
        def agreed():
            views = {(s["leader"], s["term"]) for s in (node.status() for node in self.running.values())}
            leader = next(iter(views))[0] if len(views) == 1 else None
            return leader if leader in self.running else None
        return wait_until(agreed)

    def followers(self) -> list[str]:
        leader = self.leader()
        return [address for address in self.running if address != leader]

    def execute(self, address: str, command: str, *args):
        return asyncio.run(self.running[address].execute(command, *args))

    def stock(self, address: str, event_id: str = "evt-1"):
        stock = self.running[address].read(main.find_stock, event_id)
        return stock and stock.available_tickets


@pytest.fixture
def cluster(tmp_path):
    cluster = Cluster(tmp_path)
    yield cluster
    cluster.close()


def reserve_args(order_id: str, quantity: int = 1) -> tuple:
    return "reserve", order_id, "evt-1", quantity, main.now_iso()


# --- Eleição e replicação ---------------------------------------------------------------

def test_the_three_replicas_elect_exactly_one_leader(cluster):
    leader = cluster.leader()

    roles = {address: node.status()["role"] for address, node in cluster.running.items()}

    assert roles.pop(leader) == "leader"
    assert set(roles.values()) == {"follower"}


def test_a_write_on_the_leader_reaches_every_replica(cluster):
    leader = cluster.leader()

    cluster.execute(leader, "replace_stock", "evt-1", 20)
    result, reservation = cluster.execute(leader, *reserve_args("compra-1", 3))

    assert (result, reservation.available_tickets) == ("reserved", 17)
    for address in cluster.addresses:
        wait_until(lambda: cluster.stock(address) == 17)


def test_a_follower_forwards_the_write_to_the_leader_and_returns_its_result(cluster):
    first, second = cluster.followers()
    cluster.execute(first, "replace_stock", "evt-1", 2)

    assert cluster.execute(first, *reserve_args("compra-1", 2))[0] == "reserved"
    # A outra réplica decide com o mesmo stock: não há bilhetes para esta compra
    assert cluster.execute(second, *reserve_args("compra-2", 1)) == ("insufficient", None)


def test_200_simultaneous_reservations_over_the_three_replicas_sell_exactly_20(cluster):
    cluster.execute(cluster.leader(), "replace_stock", "evt-1", 20)
    nodes = list(cluster.running.values())

    async def buy_all():
        return await asyncio.gather(*(nodes[i % 3].execute(*reserve_args(f"compra-{i}")) for i in range(200)))

    results = [result for result, _ in asyncio.run(buy_all())]

    assert results.count("reserved") == 20
    assert results.count("insufficient") == 180
    for address in cluster.addresses:
        wait_until(lambda: cluster.stock(address) == 0)


def test_a_command_that_fails_does_not_block_the_next_ones(cluster):
    # 10**30 não cabe num INTEGER do SQLite. O comando já está no log: se a exceção saísse da máquina de
    # estados, as três réplicas ficavam para sempre a tentar aplicar a mesma entrada
    leader = cluster.leader()
    cluster.execute(leader, "replace_stock", "evt-1", 20)

    with pytest.raises(OverflowError):
        cluster.execute(leader, *reserve_args("compra-gigante", 10**30))

    assert cluster.execute(leader, *reserve_args("compra-1"))[0] == "reserved"
    for address in cluster.addresses:
        wait_until(lambda: cluster.stock(address) == 19)
