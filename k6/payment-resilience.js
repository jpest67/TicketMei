// 50 orders/s; 2 minutes of Payment degradation.
import http from 'k6/http';
import { check, sleep } from 'k6';

const gateway = __ENV.GATEWAY_URL || 'http://api-gateway:8000';
const payment = __ENV.PAYMENT_URL || 'http://payment:8004';
const inventory = __ENV.INVENTORY_URL || 'http://inventory:8005';
const eventId = __ENV.EVENT_ID || 'evt-101';

export const options = {
  scenarios: {
    orders: {
      executor: 'constant-arrival-rate',
      rate: 50,
      timeUnit: '1s',
      duration: '4m',
      preAllocatedVUs: 300,
      maxVUs: 400,
      exec: 'orders'
    },
    faults: {
      executor: 'shared-iterations',
      vus: 1,
      iterations: 1,
      startTime: '1m',
      maxDuration: '150s',
      exec: 'faults'
    }
  },
  thresholds: {
    checks: ['rate==1'],
    dropped_iterations: ['count==0']
  }
};

function configure(delayMs) {
  const r = http.post(payment + '/payments/configure-faults',
    JSON.stringify({ errorRate: 0, delayMs }),
    { headers: { 'Content-Type': 'application/json' } });
  if (!check(r, { 'fault configuration accepted': r => r.status === 200 })) {
    throw new Error('Cannot configure Payment');
  }
}

export function setup() {
  const event = http.get(gateway + '/events/' + eventId);
  if (event.status !== 200) throw new Error('Test event must exist in Catalog');
  const stock = http.get(inventory + '/inventory/' + eventId,
    {responseCallback:http.expectedStatuses(200,404)});
  // 50 purchases/s for 240 s: avoid confusing stock exhaustion with Payment failures.
  if (stock.status === 404) {
    const prepared = http.post(inventory + '/inventory/stock',
      JSON.stringify({event_id:eventId,total_tickets:12000}),
      {headers:{'Content-Type':'application/json'}});
    if (prepared.status !== 200 || prepared.json('available_tickets') < 12000) {
      throw new Error('Cannot prepare stock for resilience test');
    }
  } else if (stock.status !== 200 || stock.json('available_tickets') < 12000) {
    throw new Error('Choose an EVENT_ID with at least 12000 available tickets. Existing stock is not reset.');
  }
  configure(0);
  return { start: Date.now() };
}

export function faults() {
  configure(10000);
  console.log('Payment: 10-second delay enabled for 2 minutes');
  sleep(120);
  configure(0);
  console.log('Payment: normal operation restored');
}

export function orders(data) {
  const elapsed = (Date.now() - data.start) / 1000;
  const r = http.post(gateway + '/orders', JSON.stringify({
    customer_id: 'resilience-' + __VU,
    event_id: eventId, quantity: 1, email: 'teste@example.com'
  }), {
    headers: { 'Content-Type': 'application/json' },
    responseCallback: http.expectedStatuses(201, 502, 503)
  });
  check(r, { 'no unexpected HTTP status': r => [201, 502, 503].includes(r.status) });
  if (elapsed < 55 || elapsed > 210) {
    check(r, { 'healthy phase confirms purchase': r =>
      r.status === 201 && r.json('status') === 'CONFIRMED' });
  }
  if (elapsed > 90 && elapsed < 175) {
    check(r, { 'degraded phase rejects purchase': r => [502, 503].includes(r.status) });
  }
}

export function teardown() {
  configure(0);
}
