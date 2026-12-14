const express = require('express');
const http = require('http');
const prom = require('prom-client');
const { rateLimit } = require('express-rate-limit');
const { RedisStore } = require('rate-limit-redis');
const { createClient } = require('redis');

const app = express();

const redisClient = createClient({ url: 'redis://redis:6379' });
redisClient.on('error', error => console.error('Redis:', error.message));
const redisReady = redisClient.connect();

const orderLimiter = rateLimit({
  windowMs: 1000, 
  limit: Number(process.env.ORDER_RATE_LIMIT || 5),
  store: new RedisStore({
    sendCommand: async (...args) => {
      await redisReady;
      return redisClient.sendCommand(args);
    },
  }),
  message: 'Too Many Requests' 
});

const gatewayCounter = new prom.Counter({
  name: 'gateway_requests_total',
  help: 'Total de pedidos recebidos pelo API Gateway',
  labelNames: ['method', 'endpoint', 'http_status']
});

const gatewayDuration = new prom.Histogram({
  name: 'gateway_request_duration_seconds',
  help: 'Duração dos pedidos do API Gateway em segundos',
  labelNames: ['endpoint']
});

app.get('/events', (req, res) => {
  const start = performance.now();
  res.on('finish', () => {
    gatewayCounter.labels(req.method, '/events', String(res.statusCode)).inc();
    gatewayDuration.labels('/events').observe((performance.now() - start) / 1000);
  });

  const options = {
    hostname: 'catalog',
    port: 8001,
    path: '/events',
    method: 'GET'
  };
  const catalogRequest = http.request(options, catalogResponse => {
    res.writeHead(catalogResponse.statusCode, catalogResponse.headers);
    catalogResponse.pipe(res);
  });

  catalogRequest.on('error', () => {
    res.status(502).json({ error: 'Não foi possível contactar o Catalog' });
  });
  catalogRequest.end();
});

app.get('/events/:id', (req, res) => {
  const start = performance.now();
  res.on('finish', () => {
    gatewayCounter.labels(req.method, '/events/:id', String(res.statusCode)).inc();
    gatewayDuration.labels('/events/:id').observe((performance.now() - start) / 1000);
  });

  const options = {
    hostname: 'catalog',
    port: 8001,
    path: '/events/' + encodeURIComponent(req.params.id),
    method: 'GET'
  };
  const catalogRequest = http.request(options, catalogResponse => {
    res.writeHead(catalogResponse.statusCode, catalogResponse.headers);
    catalogResponse.pipe(res);
  });

  catalogRequest.on('error', () => {
    res.status(502).json({ error: 'Não foi possível contactar o Catalog' });
  });
  catalogRequest.end();
});

// front door for a purchase request
//app.post('/orders'...) handles clients POST /orders
//orderLimitir applies the gateway's request limit
app.post('/orders', orderLimiter, (req, res) => {
  const start = performance.now();
  // when the request finishes record status and duration metrics
  res.on('finish', () => {
    gatewayCounter.labels(req.method, '/orders', String(res.statusCode)).inc();
    gatewayDuration.labels('/orders').observe((performance.now() - start) / 1000);
  });

//tell it to forward the request to the order service
  const options = {
    hostname: 'order',
    port: 8002,
    path: '/orders',
    method: 'POST',
    headers: {
      'Content-Type': req.headers['content-type'] || 'application/json'
    }
  };
  const orderRequest = http.request(options, orderResponse => {
    res.writeHead(orderResponse.statusCode, orderResponse.headers);
    orderResponse.pipe(res);
  });

  //if can't contact return 502
  orderRequest.on('error', () => {
    res.status(502).json({ error: 'Não foi possível contactar o Order' });
  });
  //forwards request body; the response from order is passed back to client
  req.pipe(orderRequest);
});

app.get('/orders/:id', (req, res) => {
  const start = performance.now();
  res.on('finish', () => {
    gatewayCounter.labels(req.method, '/orders/:id', String(res.statusCode)).inc();
    gatewayDuration.labels('/orders/:id').observe((performance.now() - start) / 1000);
  });

  const options = {
    hostname: 'order',
    port: 8002,
    path: '/orders/' + encodeURIComponent(req.params.id),
    method: 'GET'
  };
  const orderRequest = http.request(options, orderResponse => {
    res.writeHead(orderResponse.statusCode, orderResponse.headers);
    orderResponse.pipe(res);
  });

  orderRequest.on('error', () => {
    res.status(502).json({ error: 'Não foi possível contactar o Order' });
  });
  orderRequest.end();
});

app.get('/metrics', async (req, res) => {
  res.set('Content-Type', prom.register.contentType);
  res.end(await prom.register.metrics());
});

redisReady
  .then(() => {
    app.listen(8000, () => {
      console.log('API Gateway a correr na porta 8000');
    });
  })
  .catch(error => {
    console.error('Falha ao ligar ao Redis:', error);
    process.exit(1);
  });
