const { Kafka } = require('kafkajs');

// Broker desde env o por defecto al hostname del contenedor Kafka
const broker = process.env.KAFKA_BROKER || 'kafka:9092';

const kafka = new Kafka({ clientId: 'post-producer', brokers: [broker] });
const producer = kafka.producer();
const topic = 'raw-posts';

// Lista base de hashtags (20)
const HASHTAGS = [
  '#Kafka', '#NodeJS', '#Docker', '#Crypto', '#UdeA', '#SistemasDistribuidos',
  '#Microservices', '#Cloud', '#DevOps', '#JavaScript', '#TypeScript', '#AI',
  '#BigData', '#Streaming', '#Zookeeper', '#KSQL', '#Confluent', '#NoSQL',
  '#DataEngineering', '#Realtime'
];

// Usuarios/handles para menciones
const HANDLES = [
  '@ana_dev', '@juanjs', '@data_guru', '@kafka_kid', '@udea_lab', '@cloud_ops',
  '@docker_ninja', '@node_master', '@stream_fan', '@crypto_col'
];

// Plantillas de texto estilo tweet en español
const TEMPLATES = [
  'Probando {hot} con {common} hoy {mention}',
  'Aprendiendo {common} y {hot} en clase {emoji}',
  'Tips de {common} para {hot} {url}',
  'Amo {hot}, también {common} {emoji}',
  'Noticias de {hot} y {common} {mention}',
  'Nueva guía sobre {hot} y {common} {url}',
  '¡{hot} al alza! {common} domina {emoji}',
  '¿Quién más usa {hot}? {common} me sorprendió {mention}',
  'Configurando {hot} con {common} {url}',
  'Debatiendo {hot} vs {common} {emoji}'
];

const EMOJIS = ['🔥','🚀','✨','💡','📈','🧠','🛠️','💻'];

let hotSet = [];

// Elige 3 hashtags calientes cada minuto
function pickHotSet() {
  const shuffled = [...HASHTAGS].sort(() => Math.random() - 0.5);
  hotSet = shuffled.slice(0, 3);
  console.log('🔥 Nuevo conjunto de tendencias calientes:', hotSet.join(', '));
}

pickHotSet();
setInterval(pickHotSet, 60_000);

function randomItem(arr) { return arr[Math.floor(Math.random() * arr.length)]; }
function randomUsername() { return 'user_' + Math.floor(Math.random() * 1000); }
function randomHandle() { return randomItem(HANDLES); }
function randomEmoji() { return randomItem(EMOJIS); }
function randomUrl() { return 'https://t.co/' + Math.random().toString(36).slice(2, 8); }

function buildTweetText() {
  // 2 o 3 hashtags por post: uno común y uno caliente asegurado
  const common = randomItem(HASHTAGS);
  const hot = randomItem(hotSet);
  const maybeThird = Math.random() < 0.4 ? randomItem(HASHTAGS) : null;
  const tags = [common, hot, maybeThird].filter(Boolean);

  const template = randomItem(TEMPLATES);
  const text = template
    .replace('{hot}', hot)
    .replace('{common}', common)
    .replace('{mention}', Math.random() < 0.5 ? randomHandle() : '')
    .replace('{emoji}', Math.random() < 0.7 ? randomEmoji() : '')
    .replace('{url}', Math.random() < 0.4 ? randomUrl() : '');

  // Aseguramos que todos los tags elegidos estén presentes
  const tagTail = tags.filter(t => !text.includes(t)).join(' ');
  return (text + (tagTail ? (' ' + tagTail) : '')).trim();
}

async function sendLoop() {
  // Jitter alrededor de 500ms
  const delay = 350 + Math.floor(Math.random() * 300);
  setTimeout(async () => {
    try {
      const message = {
        id: Math.random().toString(36).slice(2),
        username: randomUsername(),
        text: buildTweetText(),
        lang: 'es',
        timestamp: new Date().toISOString(),
      };
      await producer.send({ topic, messages: [{ value: JSON.stringify(message) }] });
      // console.log('📣 Tweet enviado:', message.text);
    } catch (err) {
      console.error('Error enviando post:', err.message);
    }
    sendLoop();
  }, delay);
}

async function run() {
  await producer.connect();
  console.log(`Post Producer (tweets) conectado a ${broker}, publicando en '${topic}'.`);
  sendLoop();
}

run().catch(err => {
  console.error('Fallo en post-producer:', err);
  process.exit(1);
});