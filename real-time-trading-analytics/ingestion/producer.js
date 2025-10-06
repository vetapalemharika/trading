// Node.js CSV -> Kafka (Redpanda) producer
const fs = require('fs');
const path = require('path');
const csv = require('csv-parser');
const { Kafka } = require('kafkajs');

const KAFKA_BROKER = process.env.KAFKA_BROKER || 'localhost:9092';
const TOPIC = 'trade-data';
const CSV_FILE = process.env.CSV_FILE || path.join(__dirname, 'trades_data.csv');

const kafka = new Kafka({
  clientId: 'csv-producer',
  brokers: [KAFKA_BROKER],
});

const producer = kafka.producer();

async function run() {
  await producer.connect();

  console.log('Producer connected to broker', KAFKA_BROKER);
  let count = 0;

  const stream = fs.createReadStream(CSV_FILE).pipe(csv());
  for await (const row of stream) {
    // Convert fields as needed. Expect price_in_sol to be parseFloat-able.
    const message = {
      token_address: row.token_address,
      price_in_sol: parseFloat(row.price_in_sol) || 0,
      block_time: row.block_time || null,
      tx_hash: row.tx_hash || null,
      raw: row
    };

    try {
      await producer.send({
        topic: TOPIC,
        messages: [
          { value: JSON.stringify(message) }
        ]
      });
      count++;
      if (count % 100 === 0) console.log(`Sent ${count} messages`);
      // Optional: small delay to mimic streaming
      // await new Promise(r => setTimeout(r, 10));
    } catch (err) {
      console.error('Error sending message', err);
    }
  }

  console.log(`Finished streaming CSV. Total messages: ${count}`);
  await producer.disconnect();
}

run().catch(e => {
  console.error('Producer failed', e);
  process.exit(1);
});
