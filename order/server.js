const express = require('express');
// library used to allow order to communicate with rabbitmq through AMQP
const amqp = require('amqplib');
const prom = require('prom-client');
const CircuitBreaker = require('opossum');
//database related
const { DatabaseSync } = require('node:sqlite');
const { mkdirSync } = require('node:fs');
const { join } = require('node:path');
const { randomUUID } = require('node:crypto');

const app = express();
//client JSON data inside request -> req.body.
app.use(express.json());

// --- PROMETHEUS METRICS FOR PHASE 1 ---
const ordersCounter = new prom.Counter({
  name: 'orders_initiated_total',
  help: 'Compras iniciadas e transições para falha de publicação',
  labelNames: ['status']
});

const cbStateGauge = new prom.Gauge({
  name: 'circuit_breaker_state',
  help: 'Circuit Breaker State: 0={Closed}, 1={Open}, 2={Half-Open}'
});
cbStateGauge.set(0); // initial state CLOSED

const cbFallbacksTotal = new prom.Counter({
  name: 'circuit_breaker_fallbacks_total',
  help: 'Total number of Circuit Breaker fallbacks executed'
});

const paymentRequestsTotal = new prom.Counter({
  name: 'payment_client_requests_total',
  help: 'Total payment client requests',
  labelNames: ['status']
});

//node:sqlite  ORDER DATABASE
const dataFolder = join(__dirname, 'data');
mkdirSync(dataFolder, { recursive: true });
const db = new DatabaseSync(join(dataFolder, 'orders.db'));
// Enable WAL only on local storage, not the global NFS volume.
if (process.env.SQLITE_WAL === 'true') {
  db.exec('PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL');
}

db.exec(`
  CREATE TABLE IF NOT EXISTS orders (
    id TEXT PRIMARY KEY NOT NULL,
    customer_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    created_at TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    total_amount REAL NOT NULL,
    status TEXT NOT NULL,
    email TEXT NOT NULL
  )
`);

//DATA NOT OK = TRUE    DATA OK = NULL  RF2
function validarCompra(dados) {
  if (!dados) {
    return 'É necessário enviar os dados da compra';
  }
  //must be text and not empty
  if (typeof dados.customer_id !== 'string' || dados.customer_id.trim() === '') {
    return 'customer_id é obrigatório e deve ser texto';
  }

  if (typeof dados.event_id !== 'string' || dados.event_id.trim() === '') {
    return 'event_id é obrigatório e deve ser texto';
  }
  //enunciado 
  if (!Number.isInteger(dados.quantity) || dados.quantity < 1 || dados.quantity > 4) {
    return 'quantity deve ser um número inteiro entre 1 e 4';
  }
// REMINDER TO IMPLEMENT BETTER "EMAIL CHECKER" LATER IF NEEDED - [THIS IS FOR NOTIFICATION]
  if (typeof dados.email !== 'string' || dados.email.trim() === '') {
    return 'email é obrigatório e deve ser texto';
  }
  return null;
}

//"GET" EVENTS from CATALOG
async function obterEvento(eventId) {
  const resposta = await fetch('http://catalog:8001/events/' + encodeURIComponent(eventId));

  if (resposta.status === 404) {
    return null;
  }

  if (!resposta.ok) {
    throw new Error('Não foi possível consultar o Catalog');
  }

  return await resposta.json();
}

// updates de DB - adds a new value
function guardarCompra(dados, evento) {
  const compra = {
    id: randomUUID(),//not just the number 4. - does this need to check if ID already exists? how random is random?
    customer_id: dados.customer_id,
    event_id: evento.id,
    created_at: new Date().toISOString(),
    quantity: dados.quantity,
    total_amount: Math.round(evento.price_eur * 100) * dados.quantity / 100,
    status: 'PENDING',
    email: dados.email
  };

  const inserir = db.prepare(`
    INSERT INTO orders (
      id, customer_id, event_id, created_at,
      quantity, total_amount, status, email
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
  `);

  inserir.run(
    compra.id, compra.customer_id, compra.event_id, compra.created_at,
    compra.quantity, compra.total_amount, compra.status, compra.email
  );

  ordersCounter.labels('PENDING').inc();
  return compra;
}

let rabbitChannelPromise = null;

function rabbitMqConnectionOptions() {
  if (process.env.RABBITMQ_URL) return process.env.RABBITMQ_URL;

  const hostname = process.env.RABBITMQ_HOST;
  if (!hostname) return 'amqp://rabbitmq:5672';

  const username = process.env.RABBITMQ_USER;
  const password = process.env.RABBITMQ_PASSWORD;
  if (!username || !password) {
    throw new Error('RABBITMQ_USER and RABBITMQ_PASSWORD are required when RABBITMQ_HOST is set');
  }

  return {
    protocol: 'amqp',
    hostname,
    port: Number(process.env.RABBITMQ_PORT || 5672),
    username,
    password,
    vhost: process.env.RABBITMQ_VHOST || '/'
  };
}

async function getRabbitChannel() {
  if (!rabbitChannelPromise) {
    rabbitChannelPromise = (async () => {
      const ligacao = await amqp.connect(rabbitMqConnectionOptions());
      ligacao.on('error', erro => {
        console.error('Erro na ligação ao RabbitMQ:', erro.message);
        rabbitChannelPromise = null;
      });
      ligacao.on('close', () => {
        rabbitChannelPromise = null;
      });

      const canal = await ligacao.createConfirmChannel();
      canal.on('error', erro => {
        console.error('Erro no canal RabbitMQ:', erro.message);
        rabbitChannelPromise = null;
      });

      const fila = 'order_created';
      await canal.assertQueue(fila, { durable: true });
      await canal.assertExchange('orders.exchange', 'direct', { durable: true });
      await canal.bindQueue(fila, 'orders.exchange', 'OrderCreated');
      return canal;
    })().catch(err => {
      rabbitChannelPromise = null;
      throw err;
    });
  }
  return rabbitChannelPromise;
}

async function publicarCompra(compra) {
  const canal = await getRabbitChannel();
  const mensagem = {
    type: 'OrderCreated',
    order_id: compra.id,
    email: compra.email
  };
  canal.publish(
    'orders.exchange',
    'OrderCreated',
    Buffer.from(JSON.stringify(mensagem)),
    { persistent: true }
  );
  await canal.waitForConfirms();
}

// --- PAYMENT FUNCTION FOR CIRCUIT BREAKER ---
const sleep = (ms) => new Promise(resolve => setTimeout(resolve, ms));

async function makePaymentCall(compra) {
  // up to 3 tries (2 retries with jitter)
  let attempt = 0;
  const maxAttempts = 3;

  while (attempt < maxAttempts) {
    if (paymentBreaker.opened) {          //need to stop retries
      throw new Error('Circuit is open');
    }
    attempt++;
    try {
      const resposta = await fetch('http://payment:8004/payments', {
        method: 'POST',
        signal: AbortSignal.timeout(1500),
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          order_id: compra.id,
          amount: compra.total_amount
        })
      });

      if (resposta.ok) {
        paymentRequestsTotal.labels('2xx').inc();
        return true;
      } else {
        paymentRequestsTotal.labels(resposta.status.toString()).inc();
        const erro = new Error('Payment failed');
        erro.httpStatus = resposta.status;
        throw erro;
      }
    } catch (erro) {
      if (erro.name === 'TimeoutError') {
         paymentRequestsTotal.labels('timeout').inc();
      } else if (!erro.httpStatus) {
      paymentRequestsTotal.labels('network_error').inc();
      }
// 500 responses were being counted as timeouts
      if (attempt >= maxAttempts || paymentBreaker.opened || erro.httpStatus < 500) {
        throw erro;
      }
      // Jitter: random delay between 100ms and 500ms
      const jitter = Math.floor(Math.random() * 400) + 100;
      await sleep(jitter);
    }
  }
}

// --- OPOSSUM CIRCUIT BREAKER CONFIGURATION ---
const breakerOptions = {
  timeout: false, // -- each fetch has it's own 1500 milisecond timeout
  errorThresholdPercentage: 50, // When 50% of requests fail, open the circuit
  resetTimeout: 10000 // After 10 seconds, try to semi-open the circuit
};

const paymentBreaker = new CircuitBreaker(makePaymentCall, breakerOptions);

// Update Prometheus Gauge on state changes
paymentBreaker.on('close', () => cbStateGauge.set(0));
paymentBreaker.on('open', () => cbStateGauge.set(1));
paymentBreaker.on('halfOpen', () => cbStateGauge.set(2));

// Track fallbacks
paymentBreaker.fallback((compra, error) => {
  cbFallbacksTotal.inc();
  // Return a specific object so we know fallback was triggered
  return { fallback: true, message: error.message }; 
});

// Order orchestrates the local transactions in Inventory and Payment.
const sagaStarted = new prom.Counter({name:'saga_transactions_initiated_total', help:'Checkout sagas started'});
const sagaSuccess = new prom.Counter({name:'saga_transactions_success_total', help:'Checkout sagas confirmed'});
const sagaAborted = new prom.Counter({name:'saga_transactions_aborted_total', help:'Checkout sagas aborted'});
const sagaCompensations = new prom.Counter({name:'saga_compensations_executed_total', help:'Inventory compensation attempts', labelNames:['outcome']});
const sagaDuration = new prom.Histogram({name:'saga_duration_seconds', help:'Checkout saga duration', labelNames:['outcome'], buckets:[0.1,0.5,1,2,5,10,30]});

async function inventoryCall(operation, compra) { //http client for inventory
  const response = await fetch((process.env.INVENTORY_URL || 'http://inventory:8005') + '/inventory/' + operation, {
    method:'POST', headers:{'Content-Type':'application/json'}, signal:AbortSignal.timeout(5000),
    body:JSON.stringify({order_id:compra.id, event_id:compra.event_id, quantity:compra.quantity})
  });
  const data = await response.json();
  if (!response.ok) {
    const error = new Error(data.error || 'Inventory failed'); error.httpStatus = response.status; throw error;
  }
  return data;
}
function updateOrder(compra, status) {
  db.prepare('UPDATE orders SET status = ? WHERE id = ?').run(status, compra.id);
  compra.status = status;
  ordersCounter.labels(status).inc();
}
async function compensate(compra) {
  for (let attempt = 0; attempt < 3; attempt++) {
    try {
      await inventoryCall('release', compra);
      sagaCompensations.labels('success').inc();
      return true;
    } catch (error) {
      sagaCompensations.labels('failed').inc();
      console.error('Inventory compensation failed:', compra.id, error.message);
      if (attempt < 2) await sleep(100 + Math.floor(Math.random() * 400));
    }
  }
  return false;
}

// validarCompra -> obterEvento -> guardarCompra (PENDING)
// -> inventoryCall('reserve') -> paymentBreaker.fire(compra)
// On uncertain reservation or payment failure:
//   compensate(compra) -> inventoryCall('release')
//   -> updateOrder(compra, 'FAILED' or 'COMPENSATION_PENDING')
// On payment success:
//   updateOrder(compra, 'CONFIRMED') -> publicarCompra(compra) -> HTTP 201nd to client
app.post('/orders', async (req, res) => {
  //validation
  const erro = validarCompra(req.body); //checks for costumer ID, event, ID, quantity, email
  if (erro) {
    return res.status(400).json({ error: erro });
  }
  //get info from catalog
  let evento;
  try {
    evento = await obterEvento(req.body.event_id); //asks catalog for event
  } catch (erro) {
    console.error('Erro ao consultar o Catalog:', erro.message);
    return res.status(502).json({ error: 'Não foi possível consultar o Catalog' });
  }

  if (!evento) {
    return res.status(404).json({ error: 'Evento não encontrado' });
  }

  // saves order
  let compra;
  try {
    compra = guardarCompra(req.body, evento); //creates ID, calculates total, saves ORDER as pending
  } catch (erro) {
    console.error('Erro ao guardar a compra:', erro.message);
    return res.status(500).json({ error: 'Não foi possível guardar a compra' });
  }

  // saga is that thing when you need to cancel/abort an operation and in order to do that you need to "manually" revert previous operations
  sagaStarted.inc();
  const finishSaga = sagaDuration.startTimer(); //metrics
  try {
    await inventoryCall('reserve', compra); //inventory reserves the requested tickets for this order
  } catch (error) {
    // Explicit 4xx rejection means no reservation. Network/5xx outcomes are uncertain.
    const rejected = error.httpStatus >= 400 && error.httpStatus < 500;
    const released = rejected || await compensate(compra);
    updateOrder(compra, released ? 'FAILED' : 'COMPENSATION_PENDING');//if it released it becomes failed, if release fails it becomes compensation pending
    sagaAborted.inc();
    finishSaga({outcome:'aborted'});
    return res.status(rejected ? error.httpStatus : 503).json({error: rejected ? error.message : 'Inventory unavailable', order_id:compra.id, status:compra.status});
  }

  let paymentResult;
  try { paymentResult = await paymentBreaker.fire(compra); } //makepaymentcall(compra) through circuit breaker
  catch (error) { paymentResult = {fallback:true}; } // if circuit open or call fails
  if (paymentResult?.fallback) {  //compensate, release the tickets
    const released = await compensate(compra); //release tickets
    updateOrder(compra, released ? 'FAILED' : 'COMPENSATION_PENDING'); // success = FAILED otherwise COMPENSATION_PENDING
    sagaAborted.inc();
    finishSaga({outcome:'aborted'});
    return res.status(paymentBreaker.opened ? 503 : 502).json({ //503 if circuit open 502 if closed
      error: paymentBreaker.opened ? 'Payment system unavailable, try again later' : 'Payment failed',
      order_id:compra.id, status:compra.status
    });
  }
  // Payment succeeded: do not release its tickets if confirmation/notification fails.
  try { updateOrder(compra, 'CONFIRMED'); } //saves confirmed status in orders db
  catch (error) { // if db update fails
    console.error('Paid order requires reconciliation:', compra.id, error.message);
    finishSaga({outcome:'reconciliation_required'});
    return res.status(500).json({error:'Payment succeeded but order confirmation failed', order_id:compra.id});
  }
  sagaSuccess.inc();
  finishSaga({outcome:'success'});

  //publishes order
  try {
    await publicarCompra(compra);
  } catch (erro) {
    console.error('Erro ao publicar a compra:', erro.message);
    // Keep the paid purchase CONFIRMED; publication failure needs reconciliation.
    return res.status(503).json({
      error: 'Não foi possível confirmar a publicação da compra no RabbitMQ',
      order_id: compra.id
    });
  }

  //respond to client
  res.status(201).json(compra);
});

// gets values from DB
app.get('/orders/:id', (req, res) => {
  const compra = db.prepare('SELECT * FROM orders WHERE id = ?').get(req.params.id);

  if (!compra) {
    return res.status(404).json({ error: 'Compra não encontrada' });
  }

  res.json(compra);
});

app.get('/metrics', async (req, res) => {
  res.set('Content-Type', prom.register.contentType);
  res.end(await prom.register.metrics());
});

app.listen(8002, () => {
  console.log('Order a correr na porta 8002');
});
