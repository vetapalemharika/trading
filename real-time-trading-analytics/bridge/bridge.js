const { Kafka } = require('kafkajs');
const WebSocket = require('ws');

const KAFKA_BROKER = process.env.KAFKA_BROKER || 'localhost:9092';
const TOPIC = 'rsi-data';
const WS_PORT = process.env.WS_PORT || 4000;

const kafka = new Kafka({
  clientId: 'rsi-ws-bridge',
  brokers: [KAFKA_BROKER],
});

const consumer = kafka.consumer({ groupId: 'rsi-ws-bridge-group' });

const wss = new WebSocket.Server({ port: WS_PORT });
wss.on('connection', (ws) => {
  console.log('Client connected to WS bridge');
});

async function run() {
  await consumer.connect();
  await consumer.subscribe({ topic: TOPIC, fromBeginning: false });
  console.log('WS Bridge connected to Kafka, topic:', TOPIC);

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      if (!message.value) return;
      const payload = message.value.toString();
      // Broadcast to all clients
      wss.clients.forEach((client) => {
        if (client.readyState === WebSocket.OPEN) {
          client.send(payload);
        }
      });
    }
  });
}

wss.on('listening', () => {
  console.log(`WebSocket server listening on ws://localhost:${WS_PORT}`);
});

run().catch(e => {
  console.error('Bridge failed', e);
  process.exit(1);
});
