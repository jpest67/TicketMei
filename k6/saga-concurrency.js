import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const gateway = __ENV.GATEWAY_URL || 'http://api-gateway:8000';
const inventory = __ENV.INVENTORY_URL || 'http://inventory:8005';
const payment = __ENV.PAYMENT_URL || 'http://payment:8004';
const order = __ENV.ORDER_URL || 'http://order:8002';
const eventId = __ENV.EVENT_ID || 'evt-104';
const headers = { 'Content-Type': 'application/json' };
const confirmed = new Counter('saga_test_confirmed');
const rejected = new Counter('saga_test_out_of_stock');
const latency = new Trend('saga_test_checkout_duration', true);
const launchDelay = new Trend('saga_test_launch_delay', true);

export const options = {
  scenarios: { purchases: {
    executor: 'per-vu-iterations', vus: 1000, iterations: 1, maxDuration: '2m'
  } },
  thresholds: {
    checks: ['rate==1'],
    saga_test_confirmed: ['count==20'],
    saga_test_out_of_stock: ['count==980'],
    saga_test_launch_delay: ['max<1000']
  }
};

export function setup() {
  const metrics = http.get(order + '/metrics');
  if (metrics.status !== 200 || !/^circuit_breaker_state 0\s*$/m.test(metrics.body)) {
    throw new Error('Circuit must be CLOSED before this healthy concurrency test. Recover or restart Order first.');
  }
  const event = http.get(gateway + '/events/' + eventId);
  if (event.status !== 200) throw new Error('Test event must exist in Catalog');
  const previous = http.get(inventory + '/inventory/' + eventId, {responseCallback:http.expectedStatuses(200,404)});
  if (previous.status !== 404 && previous.status !== 200) throw new Error('Cannot inspect stock');
  if (previous.status === 200 && previous.json('available_tickets') !== previous.json('total_tickets')) {
    throw new Error('Event already has allocated tickets; choose a different unused EVENT_ID. No data reset.');
  }
  const stock = http.post(inventory + '/inventory/stock', JSON.stringify({event_id:eventId,total_tickets:20}), {headers});
  if (stock.status !== 200 || stock.json('available_tickets') !== 20) throw new Error('Cannot prepare 20 tickets');
  const faults = http.post(payment + '/payments/configure-faults', JSON.stringify({errorRate:0,delayMs:0}), {headers});
  if (faults.status !== 200) throw new Error('Cannot restore healthy Payment');
  return {startAt:Date.now()+10000};
}

export default function(data) {
  const wait = data.startAt-Date.now();
  if (wait > 0) sleep(wait/1000);
  launchDelay.add(Math.max(0,Date.now()-data.startAt));
  const response = http.post(gateway + '/orders', JSON.stringify({
    customer_id:'saga-concurrency-'+__VU, event_id:eventId, quantity:1, email:'teste@example.com'
  }), {headers, responseCallback:http.expectedStatuses(201,409)});
  let body = {};
  try { body = response.json(); } catch (_) { /* Check below reports malformed replies. */ }
  const success = response.status === 201 && body.status === 'CONFIRMED';
  const noStock = response.status === 409 && body.status === 'FAILED' && body.error === 'Insufficient stock';
  if (!success && !noStock) console.error('Unexpected checkout: ' + JSON.stringify({vu:__VU,status:response.status,body:response.body}));
  confirmed.add(success ? 1 : 0);
  rejected.add(noStock ? 1 : 0);
  latency.add(response.timings.duration, {outcome:success ? 'confirmed' : noStock ? 'out_of_stock' : 'unexpected'});
  check(response, {'confirmed or explicitly rejected for stock': () => success || noStock});
  const id = body.id || body.order_id;
  if (id) {
    const saved = http.get(gateway+'/orders/'+id);
    check(saved, {'persisted order matches response': r => r.status === 200 && r.json('status') === body.status});
  }
}

export function teardown() {
  const final = http.get(inventory+'/inventory/'+eventId);
  check(final, {'20 tickets allocated, zero remaining': r => r.status === 200 && r.json('total_tickets') === 20 && r.json('available_tickets') === 0});
  console.log('Final inventory: '+final.body);
}
