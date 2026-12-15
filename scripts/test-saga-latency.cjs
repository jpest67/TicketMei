// Integrated test against the local Compose services. Run without other purchases.
// Uses real test purchases; never deletes data or releases confirmed tickets.
const assert = require('node:assert/strict');
const { writeFileSync, mkdirSync } = require('node:fs');
const { dirname } = require('node:path');
const gateway = process.env.GATEWAY_URL || 'http://localhost:8000';
const inventory = process.env.INVENTORY_URL || 'http://localhost:8005';
const payment = process.env.PAYMENT_URL || 'http://localhost:8004';
const order = process.env.ORDER_URL || 'http://localhost:8002';
const event = process.env.EVENT_ID || 'evt-102';
const samples = Number(process.env.SAMPLES || 5);
const output = process.argv[2];
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
async function request(url, body) {
  const start = performance.now();
  const response = await fetch(url, {method: body ? 'POST' : 'GET',
    headers: {'Content-Type':'application/json'},
    ...(body ? {body:JSON.stringify(body)} : {}), signal:AbortSignal.timeout(20000)});
  const text = await response.text();
  let data; try { data = JSON.parse(text); } catch { data = text; }
  return {status:response.status, data, ms:performance.now()-start};
}
async function faults(errorRate) {
  assert.equal((await request(payment+'/payments/configure-faults', {errorRate,delayMs:0})).status,200);
}
async function stock() {
  const result = await request(inventory+'/inventory/'+event);
  assert.equal(result.status,200); return result.data;
}
async function metrics() {
  const result = await request(order+'/metrics'); assert.equal(result.status,200); return result.data;
}
function compensations(text) {
  return Number(text.match(/^saga_compensations_executed_total\{outcome="success"\} ([\d.e+]+)/m)?.[1] || 0);
}
async function purchase() {
  return request(gateway+'/orders', {customer_id:'latency-'+Date.now(),event_id:event,quantity:1,email:'teste@example.com'});
}
async function saved(id, status) {
  const result = await request(gateway+'/orders/'+id);
  assert.equal(result.status,200); assert.equal(result.data.status,status);
}
async function main() {
  assert(Number.isInteger(samples) && samples > 0 && samples <= 20, 'SAMPLES must be 1..20');
  assert.equal((await request(gateway+'/events/'+event)).status,200);
  assert.match(await metrics(), /^circuit_breaker_state 0\s*$/m, 'Start with the circuit CLOSED');
  const previous = await request(inventory+'/inventory/'+event);
  if (previous.status === 404) {
    assert.equal((await request(inventory+'/inventory/stock',{event_id:event,total_tickets:samples+1})).status,200);
  } else assert.equal(previous.status,200);
  const initial = await stock();
  assert(initial.available_tickets >= samples+1, 'Need SAMPLES+1 available tickets; no existing stock is reset');
  const rows=[];
  try {
    await faults(0);
    for (let i=0; i<samples; i++) {
      // Following a failed Payment, allow the breaker to admit a recovery probe.
      if (i) await sleep(11000);
      const before = await stock();
      const ok = await purchase();
      assert.equal(ok.status,201,JSON.stringify(ok.data));
      assert.equal(ok.data.status,'CONFIRMED'); await saved(ok.data.id,'CONFIRMED');
      assert.equal((await stock()).available_tickets,before.available_tickets-1);
      assert.match(await metrics(), /^circuit_breaker_state 0\s*$/m);
      rows.push({outcome:'confirmed',order_id:ok.data.id,ms:ok.ms});
      await sleep(1100); // Respect the normal Gateway rate limit.
      const count = compensations(await metrics());
      await faults(100);
      const failed = await purchase();
      assert([502,503].includes(failed.status),JSON.stringify(failed.data));
      assert.equal(failed.data.status,'FAILED'); await saved(failed.data.order_id,'FAILED');
      assert.equal((await stock()).available_tickets,before.available_tickets-1);
      assert.equal(compensations(await metrics()),count+1,'Must really execute compensation');
      rows.push({outcome:'compensated',order_id:failed.data.order_id,ms:failed.ms});
      await faults(0);
      console.log(`Pair ${i+1}/${samples}: confirmed ${ok.ms.toFixed(1)} ms; compensated ${failed.ms.toFixed(1)} ms`);
    }
    // Close the breaker again with one normal purchase, outside latency samples.
    await sleep(11000);
    const recovery = await purchase(); assert.equal(recovery.status,201);
    await saved(recovery.data.id,'CONFIRMED');
    assert.match(await metrics(), /^circuit_breaker_state 0\s*$/m);
    assert.equal((await stock()).available_tickets,initial.available_tickets-samples-1);
    const summary = ['confirmed','compensated'].map(outcome => {
      const values=rows.filter(r=>r.outcome===outcome).map(r=>r.ms).sort((a,b)=>a-b);
      return {outcome,count:values.length,mean_ms:values.reduce((a,b)=>a+b,0)/values.length,p95_ms:values[Math.ceil(.95*values.length)-1]};
    });
    const report={date:new Date().toISOString(),event,description:'Sequential HTTP checkout timings; compensated = forced Payment HTTP 500 with retries. Small functional sample, not a load benchmark.',summary,rows,recovery_order_id:recovery.data.id};
    if(output) { mkdirSync(dirname(output),{recursive:true}); writeFileSync(output,JSON.stringify(report,null,2)+'\n'); }
    console.table(summary); console.log('PASS: purchases, compensations, stock and circuit recovery verified.');
  } finally { await faults(0); }
}
main().catch(error=>{console.error(error);process.exitCode=1;});
