const express = require('express');
const prom = require('prom-client');
const { DatabaseSync } = require('node:sqlite');
const { mkdirSync } = require('node:fs');
const { join } = require('node:path');

const app = express();
app.use(express.json());
const folder = join(__dirname, 'data');
mkdirSync(folder, { recursive: true });
const db = new DatabaseSync(join(folder, 'inventory.db'));
db.exec(`
  CREATE TABLE IF NOT EXISTS stock (
    event_id TEXT PRIMARY KEY,
    total_tickets INTEGER NOT NULL CHECK(total_tickets >= 0),
    available_tickets INTEGER NOT NULL CHECK(available_tickets >= 0 AND available_tickets <= total_tickets)
  );
  CREATE TABLE IF NOT EXISTS reservations (
    order_id TEXT PRIMARY KEY,
    event_id TEXT NOT NULL,
    quantity INTEGER NOT NULL CHECK(quantity > 0),
    status TEXT NOT NULL CHECK(status IN ('RESERVED','RELEASED'))
  );
`);

// Keep stock and reservation changes in the same local transaction.
function transaction(fn) {
  db.exec('BEGIN IMMEDIATE');
  try { const result = fn(); db.exec('COMMIT'); return result; }
  catch (error) { db.exec('ROLLBACK'); throw error; }
}
function fail(status, message) {
  const error = new Error(message); error.status = status; throw error;
}
const text = value => typeof value === 'string' && value.trim().length > 0;
const stock = event => db.prepare('SELECT * FROM stock WHERE event_id = ?').get(event);

app.get('/metrics', async (req, res) => {
  res.set('Content-Type', prom.register.contentType);
  res.end(await prom.register.metrics());
});
const requests = new prom.Counter({name:'inventory_requests_total', help:'Inventory operations by outcome', labelNames:['operation','http_status']});
app.use('/inventory', (req, res, next) => {
  const operation = req.method === 'GET' ? 'get' : req.path.slice(1);
  res.on('finish', () => requests.labels(['stock','reserve','release','get'].includes(operation) ? operation : 'other', String(res.statusCode)).inc());
  next();
});

app.post('/inventory/stock', (req, res) => {
  const { event_id, total_tickets } = req.body || {};
  if (!text(event_id) || !Number.isSafeInteger(total_tickets) || total_tickets < 0) return res.status(400).json({error:'Valid event_id and non-negative total_tickets required'});
  const result = transaction(() => {
    const current = stock(event_id);
    const reserved = current ? current.total_tickets - current.available_tickets : 0;
    if (total_tickets < reserved) fail(409, 'Total cannot be smaller than allocated tickets');
    db.prepare(`INSERT INTO stock VALUES (?, ?, ?)
      ON CONFLICT(event_id) DO UPDATE SET total_tickets=excluded.total_tickets, available_tickets=excluded.available_tickets`)
      .run(event_id, total_tickets, total_tickets - reserved);
    return stock(event_id);
  });
  res.json(result);
});

for (const operation of ['reserve','release']) {
  app.post('/inventory/' + operation, (req, res) => {
    const { order_id, event_id, quantity } = req.body || {}; //check the request, valid /not missing ID, positive integer
    if (!text(order_id) || !text(event_id) || !Number.isSafeInteger(quantity) || quantity <= 0) return res.status(400).json({error:'Valid order_id, event_id and positive quantity required'});
    const result = transaction(() => { //make change transactional, sqlite transaction - if operation succeeds it commits, if an error is thrown it rolls back. allows - updating available and updating reservation can happen together
      const previous = db.prepare('SELECT * FROM reservations WHERE order_id = ?').get(order_id); //check for existing reservation
      if (previous && (previous.event_id !== event_id || previous.quantity !== quantity)) fail(409, 'Order reservation data mismatch'); //(there should be at most one reservation record per order)
      if (operation === 'reserve') { // if operation is reserve
        if (previous?.status === 'RELEASED') fail(409, 'Reservation already released'); // released reservation can't be revived
        if (!previous) {
          if (!stock(event_id)) fail(404, 'Event stock not configured'); // this probably never happens
          const update = db.prepare('UPDATE stock SET available_tickets = available_tickets - ? WHERE event_id = ? AND available_tickets >= ?').run(quantity, event_id, quantity);
          if (!update.changes) fail(409, 'Insufficient stock'); //updates only if enough tickets are still available, no update means no stock - 409
          db.prepare("INSERT INTO reservations VALUES (?, ?, ?, 'RESERVED')").run(order_id, event_id, quantity); //finally RESERVED
        }
      } else { //on release
        if (previous?.status === 'RESERVED') {
          db.prepare('UPDATE stock SET available_tickets = available_tickets + ? WHERE event_id = ?').run(quantity, event_id); //add quantity back to inventory
          db.prepare("UPDATE reservations SET status = 'RELEASED' WHERE order_id = ?").run(order_id); //updates to released
        } else if (!previous) {
          // prevents a late reserve that arrives after a release.
          db.prepare("INSERT INTO reservations VALUES (?, ?, ?, 'RELEASED')").run(order_id, event_id, quantity);
        }
      }
      return {order_id, status: operation === 'reserve' ? 'RESERVED' : 'RELEASED', ...stock(event_id)}; //return id, status and stock count
    });
    res.json(result);
  });
}
app.get('/inventory/:event_id', (req, res) => {
  const result = stock(req.params.event_id);
  if (!result) return res.status(404).json({error:'Event stock not configured'});
  res.json(result);
});
app.use((error, req, res, next) => {
  if (!error.status) console.error(error);
  res.status(error.status || 500).json({error: error.status ? error.message : 'Inventory operation failed'});
});
app.listen(8005, () => console.log('Inventory listening on port 8005'));
