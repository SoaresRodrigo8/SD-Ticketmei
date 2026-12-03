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


# --- Falhas -----------------------------------------------------------------------------

def test_when_the_leader_dies_another_takes_over_with_the_same_stock(cluster):
    old_leader = cluster.leader()
    cluster.execute(old_leader, "replace_stock", "evt-1", 20)
    cluster.execute(old_leader, *reserve_args("compra-1", 3))
    old_term = cluster.running[old_leader].status()["term"]

    cluster.stop(old_leader)

    new_leader = cluster.leader()
    assert new_leader != old_leader
    assert cluster.running[new_leader].status()["term"] > old_term
    assert cluster.execute(new_leader, *reserve_args("compra-2", 1))[1].available_tickets == 16


def test_killing_the_leader_under_load_never_sells_too_much_nor_loses_a_sale(cluster):
    # Cada cliente insiste com o mesmo order_id até ter uma resposta, como o Order e o k6. No fim, as compras
    # com resposta 200 têm de ser exatamente as que estão registadas nas réplicas que sobraram.
    leader = cluster.leader()
    cluster.execute(leader, "replace_stock", "evt-1", 100)
    sold = set()

    async def customer(number: int):
        while True:
            alive = [n for a, n in cluster.running.items() if a != leader or not killed.is_set()]
            try:
                result, _ = await alive[number % len(alive)].execute(*reserve_args(f"compra-{number}"))
            except raft.NoQuorumError:
                continue
            if result in ("reserved", "duplicate"):
                sold.add(f"compra-{number}")
            return

    async def scenario():
        customers = [asyncio.create_task(customer(i)) for i in range(60)]
        await asyncio.sleep(0.01)
        killed.set()
        await asyncio.to_thread(cluster.stop, leader)
        customers += [asyncio.create_task(customer(i)) for i in range(60, 300)]
        await asyncio.wait_for(asyncio.gather(*customers), 30)

    killed = asyncio.Event()
    asyncio.run(scenario())

    assert len(sold) == 100
    for address in cluster.running:
        wait_until(lambda: cluster.stock(address) == 0)
        registered = cluster.running[address].read(lambda db: {
            row["order_id"] for row in db.execute("SELECT order_id FROM reservations WHERE status = 'RESERVED'")})
        assert registered == sold


def test_without_a_majority_nothing_is_sold(cluster):
    leader = cluster.leader()
    cluster.execute(leader, "replace_stock", "evt-1", 20)
    for follower in cluster.followers():
        cluster.stop(follower)

    started = time.monotonic()
    with pytest.raises(raft.NoQuorumError):
        cluster.execute(leader, *reserve_args("compra-1"))

    assert time.monotonic() - started < 1.0  # responde antes de o Order desistir (1 s)
    assert cluster.stock(leader) == 20


def test_a_leader_without_a_majority_steps_down(cluster):
    leader = cluster.leader()
    for follower in cluster.followers():
        cluster.stop(follower)

    wait_until(lambda: cluster.running[leader].status()["role"] != "leader", timeout=5)


def test_a_replica_that_comes_back_catches_up(cluster):
    absent = cluster.followers()[0]
    cluster.stop(absent)
    leader = cluster.leader()
    cluster.execute(leader, "replace_stock", "evt-1", 20)
    cluster.execute(leader, *reserve_args("compra-1", 3))

    cluster.start(absent)

    wait_until(lambda: cluster.stock(absent) == 17)


def test_the_stock_survives_a_restart_of_the_three_replicas(cluster):
    leader = cluster.leader()
    cluster.execute(leader, "replace_stock", "evt-1", 20)
    cluster.execute(leader, *reserve_args("compra-1", 3))
    term = cluster.running[leader].status()["term"]

    for address in cluster.addresses:
        cluster.stop(address)
    for address in cluster.addresses:
        cluster.start(address)

    # O termo não pode andar para trás: é o que impede uma réplica de votar duas vezes no mesmo termo
    assert cluster.running[cluster.leader()].status()["term"] > term
    for address in cluster.addresses:
        wait_until(lambda: cluster.stock(address) == 17)
    assert cluster.execute(cluster.addresses[0], *reserve_args("compra-1", 3))[0] == "duplicate"


def test_a_replica_that_lost_its_disk_gets_a_snapshot_from_the_leader(cluster):
    lost = cluster.followers()[0]
    cluster.stop(lost)
    for file in (cluster.folder / lost.replace(":", "-")).iterdir():
        file.unlink()
    leader = cluster.leader()
    cluster.execute(leader, "replace_stock", "evt-1", 500)
    for i in range(20):
        cluster.execute(leader, *reserve_args(f"compra-{i}"))
    # O log é compactado: as entradas antigas são trocadas por um snapshot, e já não há como as repetir
    node = cluster.running[leader]
    node.forceLogCompaction()
    wait_until(lambda: node.getStatus()["log_len"] < 5)

    cluster.start(lost)

    wait_until(lambda: cluster.stock(lost) == 480)
    assert cluster.execute(lost, *reserve_args("compra-3"))[0] == "duplicate"


@pytest.mark.parametrize("command, repeated", [("reserve", True), ("release", True), ("replace_stock", False)])
def test_only_idempotent_commands_are_repeated_when_the_leader_changes(cluster, monkeypatch, command, repeated):
    # A resposta perde-se com a mudança de líder, mas o comando pode ter sido confirmado. Repetir uma reserva
    # não desconta duas vezes; repetir o replace_stock apagava as reservas feitas entre as duas tentativas
    leader = cluster.leader()
    cluster.execute(leader, "replace_stock", "evt-1", 20)
    cluster.execute(leader, *reserve_args("compra-0", 5))
    node, attempts = cluster.running[leader], []
    apply = node._apply

    def lose_the_first_answer(name, args, callback):
        attempts.append(name)
        if len(attempts) == 1:
            callback(None, raft.FAIL_REASON.LEADER_CHANGED)
        else:
            apply(name, args, callback=callback)

    monkeypatch.setattr(node, "_apply", lose_the_first_answer)
    args = {"reserve": reserve_args("compra-1"), "release": ("release", "compra-0", main.now_iso()),
            "replace_stock": ("replace_stock", "evt-1", 20)}[command]

    if repeated:
        cluster.execute(leader, *args)
    else:
        with pytest.raises(raft.NoQuorumError):
            cluster.execute(leader, *args)

    assert len(attempts) == (2 if repeated else 1)
