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
"""

import asyncio
import logging
import sqlite3
import threading
from collections.abc import Callable
from pathlib import Path

from pysyncobj import FAIL_REASON, SyncObj, SyncObjConf, replicated

logger = logging.getLogger("inventory.raft")

ROLES = ("follower", "candidate", "leader")  # a numeração do PySyncObj


class ReplicatedDatabase(SyncObj):
    """
    Uma réplica do stock. Tem os mesmos métodos que a LocalDatabase (main.py): execute, read e close.

    node       endereço desta réplica ("host:porta", a porta do Raft)
    nodes      endereços de todas as réplicas, incluindo esta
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
        super().__init__(node, [other for other in nodes if other != node], SyncObjConf(
            # Responder depressa a cada pedido, em vez de juntar vários no mesmo envio (que junta ~100 ms)
            appendEntriesUseBatch=False,
        ))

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

    async def execute(self, command: str, *args):
        """Replica um comando e devolve o resultado dele, depois de confirmado pela maioria."""
        loop = asyncio.get_running_loop()
        done = loop.create_future()
        self._apply(command, args, callback=lambda result, error: loop.call_soon_threadsafe(
            done.set_result, (result, error)))
        result, error = await done
        if error != FAIL_REASON.SUCCESS:
            raise RuntimeError(f"Raft: erro {error}")
        if isinstance(result, Exception):
            raise result
        return result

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
