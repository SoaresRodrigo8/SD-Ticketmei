import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

// Teste das Sagas (Parte II, Fase 2). Bate diretamente no Order: o rate limiter do Gateway só deixaria
// passar 5 compras por segundo do mesmo IP.
//
//   corrida       (0 s)  1000 compradores, todos no mesmo segundo, para um evento com 20 bilhetes.
//                        Exatamente 20 compras confirmadas (201) e 980 sem bilhetes (409). Estas 980 sagas
//                        abortam logo na reserva: não reservaram nada, por isso não há nada para compensar.
//   compensacoes (60 s)  Payment com 50% de erros e bilhetes que cheguem: as compras que não conseguem pagar
//                        (502, ou 503 com o circuito aberto) libertam os bilhetes reservados (compensação).
//
// No fim (teardown) compara as três bases de dados. O GET /orders/stats e o GET /payments/stats contam
// tudo desde sempre, por isso compara-se sempre o depois com o antes (setup):
//   Order CONFIRMED = sagas SUCCEEDED = Payment SUCCESS = bilhetes vendidos no Inventory
//   980 sagas ABORTED (compras FAILED), compensações todas com sucesso, nenhuma saga a meio
//
// Latências no resumo do k6: duracao_confirmada, duracao_sem_bilhetes e duracao_compensada, por cenário.
// No Grafana: saga_duration_seconds{outcome} (dashboard TicketMei - Sagas).
//
// Correr no cluster local (com o resto parado): .\k8s-tools\k6.ps1 sagas

const ORDER_URL = __ENV.ORDER_URL || 'http://order:8002';
const PAYMENT_URL = __ENV.PAYMENT_URL || 'http://payment:8004';
const INVENTORY_URL = __ENV.INVENTORY_URL || 'http://inventory:8005';
const FAULT_ERROR_RATE = __ENV.FAULT_ERROR_RATE !== undefined ? Number(__ENV.FAULT_ERROR_RATE) : 0.5;

const BUYERS = 1000;
const RACE_EVENT = 'evt-104';
const RACE_STOCK = 20;
const RACE_EVENT_CAPACITY = 20000; // reposta no fim, para os outros testes continuarem a ter bilhetes
const COMPENSATION_EVENT = 'evt-103';
const COMPENSATION_STOCK = 55000;
const HEADERS = { 'Content-Type': 'application/json' };

// Respostas esperadas: não contam em http_req_failed
http.setResponseCallback(http.expectedStatuses(200, 201, 409, 502, 503));

const confirmed = new Counter('compras_confirmadas');
const soldOut = new Counter('compras_sem_bilhetes');
const compensated = new Counter('compras_compensadas');
const confirmedDuration = new Trend('duracao_confirmada', true);
const soldOutDuration = new Trend('duracao_sem_bilhetes', true);
const compensatedDuration = new Trend('duracao_compensada', true);

export const options = {
  scenarios: {
    corrida: { executor: 'per-vu-iterations', vus: BUYERS, iterations: 1, maxDuration: '50s', exec: 'comprarNaCorrida' },
    injetar_falha: { executor: 'shared-iterations', vus: 1, iterations: 1, startTime: '55s', exec: 'injetarFalha' },
    compensacoes: {
      executor: 'constant-arrival-rate',
      rate: 10,
      timeUnit: '1s',
      duration: '30s',
      preAllocatedVUs: 20,
      maxVUs: 100,
      startTime: '60s',
      exec: 'comprarComFalhas',
    },
    repor_normal: { executor: 'shared-iterations', vus: 1, iterations: 1, startTime: '95s', exec: 'reporNormal' },
  },
  thresholds: {
    'compras_confirmadas{scenario:corrida}': [`count==${RACE_STOCK}`],
    'compras_sem_bilhetes{scenario:corrida}': [`count==${BUYERS - RACE_STOCK}`],
    'compras_compensadas{scenario:compensacoes}': ['count>0'],
    checks: ['rate==1'],
    // Sempre verdadeiros: só servem para o resumo mostrar as latências de cada cenário em separado (na corrida
    // as 1000 compras esperam em fila no Order, o que pesa mais do que o caminho da saga)
    'duracao_confirmada{scenario:corrida}': ['p(95)>=0'],
    'duracao_sem_bilhetes{scenario:corrida}': ['p(95)>=0'],
    'duracao_confirmada{scenario:compensacoes}': ['p(95)>=0'],
    'duracao_compensada{scenario:compensacoes}': ['p(95)>=0'],
  },
};

function post(url, body, name) {
  return http.post(url, JSON.stringify(body), { headers: HEADERS, tags: { name } });
}

function setStock(event_id, total_tickets) {
  const res = post(`${INVENTORY_URL}/inventory/stock`, { event_id, total_tickets }, 'POST /inventory/stock');
  if (res.status !== 200) throw new Error(`stock de ${event_id}: ${res.status} ${res.body}`);
}

function setFaults(error_rate) {
  const res = post(`${PAYMENT_URL}/payments/configure-faults`, { error_rate, latency_seconds: 0 },
    'POST /payments/configure-faults');
  if (res.status !== 200) throw new Error(`configure-faults: ${res.status} ${res.body}`);
}

function snapshot() {
  return {
    orders: http.get(`${ORDER_URL}/orders/stats`).json(),
    payments: http.get(`${PAYMENT_URL}/payments/stats`).json(),
  };
}

function available(event_id) {
  return http.get(`${INVENTORY_URL}/inventory/${event_id}`).json('available_tickets');
}

// Um teste anterior pode ter deixado o circuito do Payment aberto ou semiaberto. Semiaberto só deixa passar
// uma compra de teste e as outras levam 503, o que estragava a corrida (21 compras compensadas numa execução).
// Compra até ter um 201: esse pagamento fecha o circuito (aberto, espera os 15 s até à compra de teste).
function closeCircuit() {
  for (let attempt = 0; attempt < 30; attempt++) {
    const order = { customer_id: 'saga-preparacao', customer_email: 'saga@exemplo.pt', event_id: 'evt-101', quantity: 1 };
    if (post(`${ORDER_URL}/orders`, order, 'POST /orders (fechar o circuito)').status === 201) return;
    sleep(1);
  }
  throw new Error('o circuito do Payment não fechou em 30 s');
}

export function setup() {
  setFaults(0);
  closeCircuit();
  setStock(RACE_EVENT, RACE_STOCK);
  setStock(COMPENSATION_EVENT, COMPENSATION_STOCK);
  return snapshot();
}

function buy(event_id) {
  const order = {
    customer_id: `saga-${__VU}`,
    customer_email: `saga${__VU}@exemplo.pt`,
    event_id,
    quantity: 1,
  };
  const res = post(`${ORDER_URL}/orders`, order, 'POST /orders');
  if (res.status === 201) {
    confirmed.add(1);
    confirmedDuration.add(res.timings.duration);
  } else if (res.status === 409) {
    soldOut.add(1);
    soldOutDuration.add(res.timings.duration);
  } else if (res.status === 502 || res.status === 503) {
    compensated.add(1);
    compensatedDuration.add(res.timings.duration);
  }
  return res;
}

export function comprarNaCorrida() {
  const res = buy(RACE_EVENT);
  check(res, {
    'corrida: 201, ou 409 sem bilhetes': (r) =>
      r.status === 201 || (r.status === 409 && r.json('error') === 'Not enough tickets'),
  });
}

export function comprarComFalhas() {
  const res = buy(COMPENSATION_EVENT);
  check(res, {
    'compensações: 201, 502 (pagamento falhou) ou 503 (circuito aberto)': (r) =>
      r.status === 201 ||
      (r.status === 502 && r.json('error') === 'Payment failed') ||
      (r.status === 503 && r.json('error') === 'Payment system unavailable, try again later'),
  });
}

export function injetarFalha() {
  setFaults(FAULT_ERROR_RATE);
}

export function reporNormal() {
  setFaults(0);
}

export function teardown(before) {
  setFaults(0);
  sleep(2); // com o Raft, os últimos comandos acabam de chegar aos seguidores
  const after = snapshot();
  const orders = (status) => after.orders.orders[status] - before.orders.orders[status];
  const sagas = (status) => after.orders.sagas[status] - before.orders.sagas[status];
  const payments = (status) => after.payments[status] - before.payments[status];
  const raceLeft = available(RACE_EVENT);
  const sold = (RACE_STOCK - raceLeft) + (COMPENSATION_STOCK - available(COMPENSATION_EVENT));

  console.log(`Order:     compras ${JSON.stringify(Object.fromEntries(Object.keys(after.orders.orders).map((s) => [s, orders(s)])))}`);
  console.log(`Order:     sagas   ${JSON.stringify(Object.fromEntries(Object.keys(after.orders.sagas).map((s) => [s, sagas(s)])))}`);
  console.log(`Payment:   ${JSON.stringify({ SUCCESS: payments('SUCCESS'), FAILED: payments('FAILED') })}`);
  console.log(`Inventory: ${sold} bilhetes vendidos; ${RACE_EVENT} com ${raceLeft} disponíveis`);

  check(null, {
    'corrida: o Inventory vendeu os 20 bilhetes e nem mais um (0 disponíveis)': () => raceLeft === 0,
    'Order CONFIRMED = sagas SUCCEEDED': () => orders('CONFIRMED') === sagas('SUCCEEDED'),
    'Payment SUCCESS = Order CONFIRMED (nenhuma compra paga sem ficar confirmada, nem o contrário)': () =>
      payments('SUCCESS') === orders('CONFIRMED'),
    'bilhetes vendidos no Inventory = Order CONFIRMED (1 bilhete por compra)': () => sold === orders('CONFIRMED'),
    'corrida: 980 sagas ABORTED e 980 compras FAILED': () =>
      sagas('ABORTED') === BUYERS - RACE_STOCK && orders('FAILED') === BUYERS - RACE_STOCK,
    'compensações: houve compensações e todas libertaram os bilhetes': () =>
      sagas('COMPENSATED') > 0 && sagas('COMPENSATION_FAILED') === 0,
    'Order CANCELLED = sagas COMPENSATED': () => orders('CANCELLED') === sagas('COMPENSATED'),
    'nenhuma saga ficou a meio (RUNNING) nem compra PENDING': () => sagas('RUNNING') === 0 && orders('PENDING') === 0,
  });

  setStock(RACE_EVENT, RACE_EVENT_CAPACITY);
  closeCircuit(); // o sistema fica pronto para usar (por exemplo, na demonstração)
}
