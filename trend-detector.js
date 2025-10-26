const { Kafka } = require('kafkajs');

const broker = process.env.KAFKA_BROKER || 'kafka:9092';
const kafka = new Kafka({ clientId: 'trend-detector', brokers: [broker] });

const consumer = kafka.consumer({ groupId: 'trend-detector-group' });
const producer = kafka.producer();

const INPUT_TOPIC = 'raw-posts';
const OUTPUT_TOPIC = 'trending-topics';

// Estado: cuentas por hashtag dentro de la ventana
let hashtagCounts = new Map();

function extractHashtags(text) {
  if (!text) return [];
  // Soporta unicode: letras y números de cualquier idioma + underscore
  const matches = text.match(/#[\p{L}\p{N}_]+/gu) || [];
  return matches;
}

function computeTop3() {
  const arr = Array.from(hashtagCounts.entries());
  arr.sort((a, b) => b[1] - a[1]);
  return arr.slice(0, 3);
}

async function startAggregationWindow() {
  setInterval(async () => {
    try {
      const top3 = computeTop3();
      const payload = JSON.stringify(top3);
      await producer.send({ topic: OUTPUT_TOPIC, messages: [{ value: payload }] });
      console.log('📊 Top 3 producido:', top3);
    } catch (err) {
      console.error('Error produciendo tendencias:', err.message);
    } finally {
      hashtagCounts.clear();
    }
  }, 10_000); // 10 segundos por ventana
}

async function run() {
  await consumer.connect();
  await producer.connect();
  console.log(`Trend Detector conectado a ${broker}.`);

  await consumer.subscribe({ topic: INPUT_TOPIC, fromBeginning: false });
  console.log(`Suscrito a '${INPUT_TOPIC}', publicará en '${OUTPUT_TOPIC}'.`);

  startAggregationWindow();

  await consumer.run({
    eachMessage: async ({ message }) => {
      try {
        const post = JSON.parse(message.value.toString());
        const hashtags = extractHashtags(post.text);
        for (const tag of hashtags) {
          const count = hashtagCounts.get(tag) || 0;
          hashtagCounts.set(tag, count + 1);
        }
      } catch (err) {
        console.error('Error procesando mensaje:', err.message);
      }
    },
  });
}

run().catch(err => {
  console.error('Fallo en trend-detector:', err);
  process.exit(1);
});