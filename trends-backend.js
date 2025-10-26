const { Kafka } = require('kafkajs');
const { WebSocketServer } = require('ws');

const broker = process.env.KAFKA_BROKER || 'kafka:9092';
const kafka = new Kafka({ clientId: 'trends-backend', brokers: [broker] });
const consumer = kafka.consumer({ groupId: 'trends-backend-group' });

const TOPIC = 'trending-topics';

// WebSocket Server
const PORT = process.env.WS_PORT || 8081;
const wss = new WebSocketServer({ port: PORT });
console.log(`📡 Trends Backend WebSocket escuchando en puerto ${PORT}`);

wss.on('connection', ws => {
  console.log('Cliente conectado a Trends Backend');
});

function broadcast(data) {
  const payload = typeof data === 'string' ? data : JSON.stringify(data);
  wss.clients.forEach(client => {
    try { client.send(payload); } catch (err) {}
  });
}

async function run() {
  await consumer.connect();
  await consumer.subscribe({ topic: TOPIC, fromBeginning: false });
  console.log(`📥 Consumidor suscrito a '${TOPIC}'.`);

  await consumer.run({
    eachMessage: async ({ message }) => {
      try {
        const arr = JSON.parse(message.value.toString());
        // arr es tipo: [["#Kafka", 105], ["#NodeJS", 88], ["#Docker", 45]]
        broadcast(arr);
      } catch (err) {
        console.error('Error en trends-backend al parsear:', err.message);
      }
    },
  });
}

run().catch(err => {
  console.error('Fallo en trends-backend:', err);
  process.exit(1);
});