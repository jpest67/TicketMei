const express = require('express');
const amqp = require('amqplib');
const client = require('prom-client');
const fs = require('fs');
const path = require('path');

const app = express();
const port = 8003;

//create file and function to save notif - probably should bring data out of catalog in future idk
const dataFolder = path.join(__dirname, 'data');
fs.mkdirSync(dataFolder, { recursive: true });
const logFile = path.join(dataFolder, 'notification_logs.jsonl');
if (!fs.existsSync(logFile)) {
  const oldLogFile = path.join(dataFolder, 'notification_logs.json');
  const registos = fs.existsSync(oldLogFile)
    ? JSON.parse(fs.readFileSync(oldLogFile, 'utf8'))
    : [];
  fs.writeFileSync(logFile, registos.map(registo => JSON.stringify(registo) + '\n').join(''));
}

function guardarNotificacao(notificacao) {
  fs.appendFileSync(logFile, JSON.stringify(notificacao) + '\n');
}


const collectDefaultMetrics = client.collectDefaultMetrics;
collectDefaultMetrics();

const notificationsProcessedTotal = new client.Counter({
  name: 'notifications_processed_total',
  help: 'Total notifications processed',
  labelNames: ['status']
});

const notificationProcessingDuration = new client.Histogram({
  name: 'notification_processing_duration_seconds',
  help: 'Duration of notification processing in seconds'
});

app.get('/metrics', async (req, res) => {
  res.set('Content-Type', client.register.contentType);
  res.end(await client.register.metrics());
});

async function connectRabbitMQ() {
  try {
    const connection = await amqp.connect(rabbitMqConnectionOptions());
    const channel = await connection.createChannel();
    const queue = 'order_created';

    await channel.assertQueue(queue, { durable: true });
    console.log("Waiting for messages in queue:", queue);

    channel.consume(queue, (msg) => {
      if (msg !== null) {
        const end = notificationProcessingDuration.startTimer();
        const orderData = JSON.parse(msg.content.toString());

        //actually saving it
        setTimeout(() => {
          try {
            const notificacao = {
              Order_id: orderData.order_id,
              Email: orderData.email,
              Status: "SENT"
            };
            guardarNotificacao(notificacao);
            console.log(JSON.stringify(notificacao));
            notificationsProcessedTotal.inc({ status: 'SENT' }); //simulation
            channel.ack(msg);
          } catch (error) {
            console.error('Erro ao registar a notificação:', error.message);
            notificationsProcessedTotal.inc({ status: 'FAILED' });
            channel.nack(msg, false, false);
          } finally {
            end();
          }
        }, 100);
      }
    });
  } catch (error) {
    console.error("Connection error, retrying in 5 seconds...", error.message);
    setTimeout(connectRabbitMQ, 5000);
  }
}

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

app.listen(port, () => {
  console.log(`Notification service is listening on port ${port}`);
  connectRabbitMQ();
});
