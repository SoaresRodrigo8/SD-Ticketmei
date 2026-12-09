"""
TicketMEI - Raft no Inventory (Parte II, Fase 3)

Três réplicas do Inventory com o mesmo stock, sem uma base de dados central. O consenso (eleição do líder e
replicação do log) é da biblioteca PySyncObj; este ficheiro liga-a aos comandos do stock (main.COMMANDS).

Como uma reserva é feita:
    1. qualquer réplica recebe o pedido HTTP. Se for um seguidor, faz de proxy: reencaminha o comando para
       o líder, pela ligação Raft;
    2. o líder acrescenta o comando ao log e envia-o aos seguidores;
    3. quando a maioria (2 de 3) o tem, a entrada fica confirmada (commit);
    4. cada réplica aplica as entradas confirmadas, todas pela mesma ordem, à sua cópia do stock: um SQLite
       em memória. A réplica que recebeu o pedido responde com o resultado que obteve.
Como as três começam iguais e aplicam os mesmos comandos pela mesma ordem, ficam iguais. Não há overbooking
porque a ordem é uma só: a reserva do último bilhete está no log antes ou depois da outra, nunca ao lado.

Quando o líder morre, os seguidores deixam de receber os sinais dele (HEARTBEAT_SECONDS) e um deles
candidata-se ao fim de um tempo aleatório (ELECTION_SECONDS), para não se candidatarem os dois ao mesmo
tempo. Só ganha quem tiver todas as entradas confirmadas, por isso nenhuma venda se perde. Durante a eleição
os comandos esperam pelo líder novo; se não houver um a tempo (por exemplo, com uma só réplica viva), a
resposta é 503 e nada é vendido: prefere-se a consistência à disponibilidade.

Disco: cada réplica guarda o log, o termo e o voto (raft.journal). Sem isso, uma réplica reiniciada podia
votar duas vezes no mesmo termo e eleger um líder sem as últimas vendas. De tempos a tempos o log é trocado
por um snapshot do stock (raft.snapshot), que também é o que recebe uma réplica que perdeu o disco.

Métricas (label node: o endereço da réplica):
    raft_is_leader                      Gauge      1 = líder, 0 = seguidor
    raft_current_term                   Gauge      termo atual (sobe em cada eleição)
    raft_commit_index                   Gauge      última entrada do log confirmada pela maioria
    raft_replication_latency_seconds    Histogram  medido só no líder: do pedido até a maioria ter a entrada
"""

import asyncio
import logging
import pickle
import sqlite3
import threading
import time
from collections.abc import Callable
from pathlib import Path

from prometheus_client import Gauge, Histogram
from pysyncobj import FAIL_REASON, SyncObj, SyncObjConf, replicated
from pysyncobj.tcp_connection import CONNECTION_STATE
from pysyncobj.transport import TCPTransport

logger = logging.getLogger("inventory.raft")

# O líder dá sinal de 50 em 50 ms. Um seguidor que não o ouça durante 0,3 a 0,7 s (ao acaso) candidata-se.
HEARTBEAT_SECONDS = 0.05
ELECTION_SECONDS = (0.3, 0.7)
# Uma réplica acabada de arrancar dá mais tempo ao líder para a encontrar. Se se candidatasse logo, pedia votos
# com um termo maior e deitava abaixo um líder saudável (o PySyncObj não tem "pre-vote").
STARTUP_SECONDS = (2.5, 3.0)
# Uma ligação sem receber nada durante este tempo está morta. Uma que não se estabeleça em 0,5 s é abandonada.
CONNECTION_TIMEOUT_SECONDS = 3.0
CONNECT_TIMEOUT_SECONDS = 0.5
PING_SECONDS = 1.0
# Quanto tempo um pedido espera pela maioria (ou por um líder novo): menos do que o 1 s do Order
COMMIT_TIMEOUT_SECONDS = 0.9
# Repetir este comando apagava as reservas feitas entre as duas tentativas. Os outros são idempotentes.
NOT_REPEATABLE = {"replace_stock"}

ROLES = ("follower", "candidate", "leader")  # a numeração do PySyncObj


IS_LEADER = Gauge("raft_is_leader", "Papel da réplica: 1 = líder, 0 = seguidor", ["node"])
CURRENT_TERM = Gauge("raft_current_term", "Termo atual do Raft", ["node"])
COMMIT_INDEX = Gauge("raft_commit_index", "Índice da última entrada do log confirmada pela maioria", ["node"])
REPLICATION_LATENCY = Histogram(
    "raft_replication_latency_seconds",
    "Tempo entre o líder receber um comando e a maioria das réplicas o ter (com 3 réplicas: líder + 1 seguidor)",
    ["node"],
    buckets=(0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0),
)


class NoQuorumError(Exception):
    """
    O comando não foi confirmado a tempo pela maioria das réplicas. Não se sabe se ainda o será: quem pediu tem
    de repetir com o mesmo order_id, ou libertar a compra (é o que o Order faz).
    """


class Transport(TCPTransport):
    """As ligações TCP entre as réplicas, com duas coisas que faltam à biblioteca e que atrasavam as eleições."""

    def __init__(self, *args):
        self._nextPing = 0.0
        super().__init__(*args)

    def _onTick(self):
        # Os seguidores não falam entre si enquanto há líder, e a biblioteca corta uma ligação parada quando a
        # vai usar: o primeiro pedido de voto perdia-se. Um "ping" por segundo mantém-nas vivas, e é também
        # assim que se nota uma réplica que morreu sem fechar a ligação. O Raft ignora esta mensagem.
        super()._onTick()
        if time.monotonic() >= self._nextPing:
            self._nextPing = time.monotonic() + PING_SECONDS
            for node in list(self._nodes):
                self.send(node, {"type": "ping"})

    def _connectIfNecessarySingle(self, node):
        # Ligar a um pod que acabou de morrer pode ficar sem resposta nenhuma, e a biblioteca esperava pelo
        # sistema operativo (até 2 minutos) sem tentar outra vez
        connection = self._connections.get(node)
        if (connection is not None and connection.state == CONNECTION_STATE.CONNECTING
                and time.monotonic() - self._lastConnectAttempt[node] > CONNECT_TIMEOUT_SECONDS):
            connection.disconnect()
        return super()._connectIfNecessarySingle(node)


class ReplicatedDatabase(SyncObj):
    """
    Uma réplica do stock. Tem os mesmos métodos que a LocalDatabase (main.py): execute, read, status e close.

    node       endereço desta réplica ("host:porta", a porta do Raft)
    nodes      endereços de todas as réplicas, incluindo esta
    folder     pasta do log e do snapshot (um disco por réplica)
    commands   {nome: função(conn, *args)}: têm de ser deterministas
    new_db     abre uma base de dados em memória com as tabelas criadas
    """

    def __init__(self, node: str, nodes: list[str], folder: Path,
                 commands: dict[str, Callable], new_db: Callable[[], sqlite3.Connection]):
        self.commands = commands
        self.new_db = new_db
        self.db = new_db()
        # A thread do Raft escreve e a dos pedidos HTTP lê, pela mesma ligação ao SQLite
        self.lock = threading.Lock()
        folder.mkdir(parents=True, exist_ok=True)
        super().__init__(node, [other for other in nodes if other != node], SyncObjConf(
            # Responder depressa a cada pedido, em vez de juntar vários no mesmo envio (que junta ~100 ms)
            appendEntriesUseBatch=False,
            appendEntriesPeriod=HEARTBEAT_SECONDS,
            raftMinTimeout=STARTUP_SECONDS[0],
            raftMaxTimeout=STARTUP_SECONDS[1],
            onReady=self._on_ready,
            # Um líder que deixe de ouvir a maioria (rede partida) demite-se, para não haver dois
            leaderFallbackTimeout=2.0,
            connectionTimeout=CONNECTION_TIMEOUT_SECONDS,
            connectionRetryTime=0.5,
            # A biblioteca guardava o IP de cada réplica durante 10 minutos
            dnsCacheTime=1.0,
            dnsFailCacheTime=1.0,
            journalFile=str(folder / "raft.journal"),
            fullDumpFile=str(folder / "raft.snapshot"),
            serializer=self._save_snapshot,
            deserializer=self._load_snapshot,
            onStateChanged=lambda old, new: logger.info("Raft: %s passou de %s a %s (termo %d)", node, ROLES[old],
                                                        ROLES[new], self.raftCurrentTerm),
        ), transportClass=Transport)
        # Lidos em cada scrape do Prometheus
        IS_LEADER.labels(node=node).set_function(self._isLeader)
        CURRENT_TERM.labels(node=node).set_function(lambda: self.raftCurrentTerm)
        COMMIT_INDEX.labels(node=node).set_function(lambda: self.raftCommitIndex)
        REPLICATION_LATENCY.labels(node=node)  # a série começa a zero, em vez de "No data"

    def _on_ready(self) -> None:
        """Esta réplica já ouviu o líder e tem o log todo: passa a reagir depressa se ele desaparecer."""
        self.conf.raftMinTimeout, self.conf.raftMaxTimeout = ELECTION_SECONDS

    @replicated
    def _apply(self, command: str, args: tuple):
        """
        Aplica um comando confirmado. Corre em todas as réplicas, uma entrada do log de cada vez.

        Uma exceção não pode sair daqui: a entrada já está no log, e o Raft voltava a aplicá-la para sempre.
        É devolvida como resultado, e só quem fez o pedido a vê (execute). A transação já foi desfeita.
        """
        with self.lock:
            try:
                return self.commands[command](self.db, *args)
            except Exception as exc:
                return exc

    def _save_snapshot(self, path: str, raft_state: tuple) -> None:
        with self.lock:
            stock = self.db.serialize()
        with open(path, "wb") as file:
            pickle.dump((stock, raft_state), file)

    def _load_snapshot(self, path: str) -> tuple:
        with open(path, "rb") as file:
            stock, raft_state = pickle.load(file)
        db = self.new_db()
        db.deserialize(stock)
        with self.lock:
            self.db.close()
            self.db = db
        return raft_state

    async def execute(self, command: str, *args):
        """
        Replica um comando e devolve o resultado dele, depois de confirmado pela maioria.

        Se o líder mudar a meio, o comando pode ter-se perdido: repete-se até ao fim do tempo. É seguro porque
        são idempotentes: a mesma compra não reserva nem liberta duas vezes (menos os de NOT_REPEATABLE).
        """
        loop = asyncio.get_running_loop()
        deadline = loop.time() + COMMIT_TIMEOUT_SECONDS
        while loop.time() < deadline:
            done = loop.create_future()

            def finish(result, error, done=done):
                if not done.done():  # o pedido já desistiu (timeout)
                    done.set_result((result, error))

            started, was_leader = time.perf_counter(), self._isLeader()
            self._apply(command, args, callback=lambda *outcome, finish=finish: loop.call_soon_threadsafe(
                finish, *outcome))
            try:
                result, error = await asyncio.wait_for(done, deadline - loop.time())
            except TimeoutError:
                break
            if error == FAIL_REASON.SUCCESS:
                if was_leader:
                    REPLICATION_LATENCY.labels(node=self.selfNode.address).observe(time.perf_counter() - started)
                if isinstance(result, Exception):
                    raise result
                return result
            if command in NOT_REPEATABLE:
                break
            await asyncio.sleep(HEARTBEAT_SECONDS)
        raise NoQuorumError(f"{command}: sem confirmação da maioria")

    def read(self, query: Callable, *args):
        """Lê a cópia desta réplica. Num seguidor pode estar atrasada uns milissegundos."""
        with self.lock:
            return query(self.db, *args)

    def status(self) -> dict:
        leader = self._getLeader()
        return {
            "node": self.selfNode.address,
            "role": ROLES[self.getStatus()["state"]],
            "leader": leader and leader.address,
            "term": self.raftCurrentTerm,
            "commit_index": self.raftCommitIndex,
        }

    def close(self) -> None:
        self.destroy_synchronous()
        self.db.close()
