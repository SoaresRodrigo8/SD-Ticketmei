import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

// Teste de falha do líder do Raft (Parte II, Fase 3): 100 utilizadores a reservar bilhetes sem parar
// durante 90 s, diretamente no Inventory. A meio (~30 s), noutro terminal, mata-se o líder:
//   .\k8s-tools\k6.ps1 raft                 (terminal 1)
//   .\k8s-tools\raft.ps1 -MatarLider        (terminal 2)
//
// O que se lê no resumo:
//   janela_sem_escritas (max)          janela da eleição: o maior intervalo entre duas escritas com sucesso
//   http_req_failed{scenario:reservas} taxa de erro (503 e ligações cortadas) durante a troca de líder
//   bilhetes_vendidos                  tem de ser exatamente o stock: nem overbooking, nem bilhetes perdidos
//   checks                             no fim, as três réplicas têm o mesmo stock e o mesmo commit index

const INVENTORY_URL = __ENV.INVENTORY_URL || 'http://inventory:8005';
const NODES = (__ENV.NODES || [0, 1, 2].map((i) => `http://inventory-${i}:8005`).join(',')).split(',');
// 100 utilizadores, uma reserva a cada 0,5 s: ~200/s. Os 12 000 bilhetes esgotam aos ~60 s, depois da falha
const STOCK = 12000;
const PACE_SECONDS = 0.5;
const EVENT = 'evt-raft';
const PROBE_EVENT = 'evt-raft-sonda';

http.setResponseCallback(http.expectedStatuses(200, 409)); // 409: já não há bilhetes

const sold = new Counter('bilhetes_vendidos');
const writeGap = new Trend('janela_sem_escritas', true);

export const options = {
  scenarios: {
    reservas: { executor: 'constant-vus', vus: 100, duration: '90s', exec: 'reservar' },
    sonda: { executor: 'constant-vus', vus: 1, duration: '90s', exec: 'sondar' },
  },
  thresholds: {
    bilhetes_vendidos: [`count==${STOCK}`],
    checks: ['rate==1'],
    'http_req_failed{scenario:reservas}': ['rate<0.05'],
  },
};

function post(path, body) {
  return http.post(`${INVENTORY_URL}${path}`, JSON.stringify(body), {
    headers: { 'Content-Type': 'application/json' },
    timeout: '3s',
    tags: { name: path },
  });
}

export function setup() {
  for (const [event_id, total_tickets] of [[EVENT, STOCK], [PROBE_EVENT, 1000000]]) {
    const res = post('/inventory/stock', { event_id, total_tickets });
    if (res.status !== 200) throw new Error(`stock de ${event_id}: ${res.status} ${res.body}`);
  }
  return { run: Date.now() };
}

// Sem resposta (ou com 503) não se sabe se a reserva ficou feita: repete-se com o mesmo order_id, que é
// idempotente, até haver uma resposta definitiva
function reserve(order_id, event_id) {
  for (;;) {
    const res = post('/inventory/reserve', { order_id, event_id, quantity: 1 });
    if (res.status === 200 || res.status === 409) return res.status;
    sleep(0.05);
  }
}

export function reservar(data) {
  const start = Date.now();
  if (reserve(`raft-${data.run}-${__VU}-${__ITER}`, EVENT) === 200) sold.add(1);
  sleep(Math.max(0, PACE_SECONDS - (Date.now() - start) / 1000));
}

// Um só utilizador sempre a escrever noutro evento: o intervalo entre dois sucessos é o tempo sem escritas
let lastSuccess = 0;

export function sondar(data) {
  reserve(`sonda-${data.run}-${__ITER}`, PROBE_EVENT);
  const now = Date.now();
  if (lastSuccess) writeGap.add(now - lastSuccess);
  lastSuccess = now;
  sleep(0.01);
}

export function teardown() {
  sleep(2); // os últimos comandos acabam de chegar aos seguidores
  const replicas = NODES.map((url) => {
    const raft = http.get(`${url}/health`).json('raft');
    const available = http.get(`${url}/inventory/${EVENT}`).json('available_tickets');
    console.log(`${raft.node}  ${raft.role}  termo ${raft.term}  commit index ${raft.commit_index}  disponíveis ${available}`);
    return { term: raft.term, commit: raft.commit_index, available };
  });
  check(replicas, {
    'as três réplicas têm o mesmo commit index': (r) => r.every((x) => x.commit === r[0].commit),
    'as três réplicas estão no mesmo termo': (r) => r.every((x) => x.term === r[0].term),
    'todas as réplicas têm 0 bilhetes disponíveis': (r) => r.every((x) => x.available === 0),
  });
}
