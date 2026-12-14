//! Fills a broker with demo data (topics, JSON / text / binary messages, keys
//! and headers). With `--live`, keeps producing so live tails can be tried.
//!
//! ```text
//! cargo run -p kafkaui-core --example seed -- localhost:9092 [--live]
//! ```

use std::time::{Duration, Instant};

use kafkaui_core::{KafkaClient, OutgoingMessage};

const STATUSES: [&str; 5] = ["CREATED", "PAID", "PREPARING", "SHIPPED", "DELIVERED"];
const CITIES: [&str; 6] = ["Paris", "Lyon", "Nantes", "Lille", "Bordeaux", "Rennes"];

fn order(i: u64) -> OutgoingMessage {
    let status = STATUSES[(i % STATUSES.len() as u64) as usize];
    let city = CITIES[(i % CITIES.len() as u64) as usize];
    OutgoingMessage {
        topic: "orders".into(),
        key: Some(format!("customer-{}", i % 12)),
        value: format!(
            r#"{{"orderId":"ORD-{i:06}","status":"{status}","amount":{:.2},"currency":"EUR","customer":{{"id":{},"city":"{city}"}},"lines":[{{"sku":"SKU-{}","qty":{}}}],"createdAt":"2026-12-14T10:{:02}:00Z"}}"#,
            12.5 + (i % 37) as f64 * 3.1,
            i % 12,
            100 + i % 9,
            1 + i % 4,
            i % 60
        ),
        headers: vec![("source".into(), "web".into()), ("trace-id".into(), format!("{:016x}", i * 7919))],
        partition: None,
    }
}

fn sensor(i: u64) -> OutgoingMessage {
    let temperature = 19.0 + ((i as f64) / 3.0).sin() * 3.0 + (i % 5) as f64 * 0.1;
    OutgoingMessage {
        topic: "sensors.temperature".into(),
        key: Some(format!("sensor-{}", i % 3 + 1)),
        value: format!(
            r#"{{"device":"sensor-{}","data":{{"temperature":{temperature:.2},"humidity":{}}},"unit":"C"}}"#,
            i % 3 + 1,
            40 + i % 20
        ),
        headers: vec![],
        partition: None,
    }
}

fn log_line(i: u64) -> OutgoingMessage {
    let level = ["INFO", "WARN", "ERROR", "DEBUG"][(i % 4) as usize];
    OutgoingMessage {
        topic: "logs.app".into(),
        key: None,
        value: format!("2026-12-14 10:00:{:02} {level} [worker-{}] Traitement du lot #{i} terminé", i % 60, i % 4),
        headers: vec![("host".into(), "srv-01".into())],
        partition: None,
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let bootstrap = args.get(1).filter(|a| !a.starts_with("--")).cloned().unwrap_or_else(|| "localhost:9092".into());
    let live = args.iter().any(|a| a == "--live");
    let client = KafkaClient::connect(&bootstrap).expect("connexion au broker");

    for (topic, partitions) in
        [("orders", 3), ("payments", 2), ("sensors.temperature", 1), ("logs.app", 2), ("binary.blobs", 1)]
    {
        match client.create_topic(topic, partitions, 1, &[]) {
            Ok(()) => println!("topic {topic} créé"),
            Err(error) => println!("topic {topic} : {error}"),
        }
    }
    std::thread::sleep(Duration::from_millis(500));

    for i in 0..300 {
        client.produce(&order(i)).expect("orders");
    }
    for i in 0..120 {
        client.produce(&sensor(i)).expect("sensors");
        client.produce(&log_line(i)).expect("logs");
    }
    for i in 0..40 {
        client
            .produce(&OutgoingMessage {
                topic: "payments".into(),
                key: Some(format!("ORD-{:06}", i * 3)),
                value: format!(
                    r#"{{"paymentId":"PAY-{i:05}","orderId":"ORD-{:06}","method":"CARD","ok":{}}}"#,
                    i * 3,
                    i % 7 != 0
                ),
                ..Default::default()
            })
            .expect("payments");
    }
    for i in 0..10u8 {
        // Not printable: shown as base64 by the UI.
        let value: String = [0u8, 1, 2, i, 255].iter().map(|b| *b as char).collect();
        let _ = client.produce(&OutgoingMessage { topic: "binary.blobs".into(), value, ..Default::default() });
    }
    println!("données de démo envoyées sur {bootstrap}");

    if live {
        println!("mode live : un message par seconde (Ctrl+C pour arrêter)");
        let start = Instant::now();
        let mut i = 1000;
        loop {
            let _ = client.produce(&order(i));
            let _ = client.produce(&sensor(i));
            if i % 3 == 0 {
                let _ = client.produce(&log_line(i));
            }
            i += 1;
            std::thread::sleep(Duration::from_secs(1));
            if start.elapsed() > Duration::from_secs(3600) {
                break;
            }
        }
    }
}
