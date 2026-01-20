const { Kafka } = require('kafkajs');
const brokers = process.env.KAFKA_BROKERS.split(',');
const kafka = new Kafka({
  clientId: 'employment-updates-producer',
  brokers,
  ssl: process.env.KAFKA_SSL === 'true',
  sasl: {
    mechanism: process.env.KAFKA_SASL_MECHANISM,
    username: process.env.KAFKA_USERNAME,
    password: process.env.KAFKA_PASSWORD
  },
  connectionTimeout: 10000,
  requestTimeout: 30000
});
const producer = kafka.producer();
let isConnected = false;
async function sendToKafka(message) {
  if (!isConnected) {
    await producer.connect();
    isConnected = true;
    console.log('Kafka ga ulandi');
  }
  await producer.send({
    topic: process.env.KAFKA_TOPIC,
    messages: [
      {
        value: JSON.stringify({
          ...message,
          sentAt: new Date().toISOString()
        })
      }
    ]
  });
  console.log('Kafka ga yuborildi');
}

module.exports = { sendToKafka };
