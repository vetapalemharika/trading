use std::collections::{HashMap, VecDeque};
use std::time::Duration;
use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::consumer::{StreamConsumer, Consumer};
use rdkafka::Message;
use serde::{Deserialize, Serialize};
use tokio::stream::StreamExt;
use tokio::time::sleep;

#[derive(Deserialize, Debug)]
struct Trade {
    token_address: String,
    price_in_sol: f64,
    block_time: Option<String>,
    tx_hash: Option<String>,
    raw: Option<serde_json::Value>,
}

#[derive(Serialize, Debug)]
struct RsiMessage {
    token_address: String,
    rsi: f64,
    timestamp: String,
    last_price: f64,
}

const RSI_PERIOD: usize = 14;

#[tokio::main]
async fn main() {
    let brokers = std::env::var("KAFKA_BROKERS").unwrap_or_else(|_| "localhost:9092".to_string());
    let group_id = "rsi-service-group";
    let input_topic = "trade-data";
    let output_topic = "rsi-data";

    // Create consumer
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .set("group.id", group_id)
        .set("enable.partition.eof", "false")
        .set("session.timeout.ms", "6000")
        .create()
        .expect("Consumer creation failed");

    consumer.subscribe(&[input_topic]).expect("Can't subscribe to topic");

    // Create producer
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()
        .expect("Producer creation failed");

    // State: per-token price deque
    let mut price_history: HashMap<String, VecDeque<f64>> = HashMap::new();

    println!("RSI service started, connecting to brokers: {}", brokers);

    // Use consumer stream
    let mut message_stream = consumer.start();

    while let Some(result) = message_stream.next().await {
        match result {
            Err(e) => {
                eprintln!("Kafka error: {}", e);
            }
            Ok(msg) => {
                if let Some(payload) = msg.payload_view::<str>().unwrap_or(None) {
                    // parse JSON
                    match serde_json::from_str::<Trade>(payload) {
                        Ok(trade) => {
                            let token = trade.token_address.clone();
                            let price = trade.price_in_sol;

                            let deque = price_history.entry(token.clone()).or_insert_with(|| VecDeque::with_capacity(RSI_PERIOD+1));
                            deque.push_back(price);
                            if deque.len() > RSI_PERIOD + 1 {
                                deque.pop_front();
                            }

                            // Only compute RSI when we have at least RSI_PERIOD + 1 samples (for changes)
                            if deque.len() >= RSI_PERIOD + 1 {
                                // compute gains and losses over the last RSI_PERIOD values of price differences
                                let mut gains_sum = 0.0;
                                let mut losses_sum = 0.0;
                                let mut prev = deque[0];
                                // We will use the last RSI_PERIOD changes (i from 1..=RSI_PERIOD)
                                for i in 1..deque.len() {
                                    let cur = deque[i];
                                    let diff = cur - prev;
                                    if diff > 0.0 {
                                        gains_sum += diff;
                                    } else {
                                        losses_sum += (-diff);
                                    }
                                    prev = cur;
                                }
                                let avg_gain = gains_sum / (RSI_PERIOD as f64);
                                let avg_loss = losses_sum / (RSI_PERIOD as f64);

                                let rsi = if avg_loss == 0.0 {
                                    100.0
                                } else {
                                    let rs = avg_gain / avg_loss;
                                    100.0 - (100.0 / (1.0 + rs))
                                };

                                let rsi_msg = RsiMessage {
                                    token_address: token.clone(),
                                    rsi,
                                    timestamp: chrono::Utc::now().to_rfc3339(),
                                    last_price: price,
                                };

                                let payload_out = serde_json::to_string(&rsi_msg).unwrap();

                                // send to rsi-data
                                let record: FutureRecord<'_, str, str> = FutureRecord::to(output_topic)
                                    .payload(&payload_out)
                                    .key(&token);

                                // send and do not block heavily (we can await short)
                                let prod = producer.send(record, Duration::from_secs(0));
                                match prod.await {
                                    Ok(delivery) => {
                                        // optionally log success
                                        // println!("Published RSI for {}: {} -> {:?}", token, rsi, delivery);
                                    }
                                    Err((e, _)) => {
                                        eprintln!("Failed to publish RSI: {}", e);
                                    }
                                }
                            }
                        }
                        Err(e) => {
                            eprintln!("Failed to parse trade: {}", e);
                        }
                    }
                }
                // Commit offset
                if let Err(e) = consumer.commit_message(&msg, rdkafka::consumer::CommitMode::Async) {
                    eprintln!("Commit failed: {}", e);
                }
            }
        }
        // small sleep to prevent busy loop in case of many messages
        sleep(Duration::from_millis(1)).await;
    }
}
