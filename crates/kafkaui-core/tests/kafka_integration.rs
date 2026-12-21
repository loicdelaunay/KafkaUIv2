//! End-to-end tests against a real broker. They run only when the
//! `KAFKA_BOOTSTRAP` environment variable is set (CI starts a Kafka 4 broker):
//!
//! ```text
//! KAFKA_BOOTSTRAP=localhost:9092 cargo test -p kafkaui-core --test kafka_integration
//! ```

use std::sync::Arc;
use std::time::{Duration, Instant};

use kafkaui_core::kafka::{TailEvent, TailTarget};
use kafkaui_core::{KafkaClient, OutgoingMessage, SearchRequest};

fn bootstrap() -> Option<String> {
    std::env::var("KAFKA_BOOTSTRAP").ok().filter(|v| !v.trim().is_empty())
}

fn unique(prefix: &str) -> String {
    format!("{prefix}-{}", rand_suffix())
}

fn rand_suffix() -> String {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    format!("{:x}", nanos)
}

fn wait_for<T>(timeout: Duration, mut f: impl FnMut() -> Option<T>) -> Option<T> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Some(value) = f() {
            return Some(value);
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    None
}

#[test]
fn end_to_end() {
    let Some(bootstrap) = bootstrap() else {
        eprintln!("KAFKA_BOOTSTRAP not set: skipping Kafka integration tests");
        return;
    };
    let client = Arc::new(KafkaClient::connect(&bootstrap).expect("connect"));
    let topic = unique("kafkaui-it");
    client.create_topic(&topic, 3, 1, &[]).expect("create topic");
    wait_for(Duration::from_secs(20), || {
        client.list_topics().ok().and_then(|t| t.into_iter().find(|t| t.name == topic))
    })
    .expect("topic listed");

    let topics = client.list_topics().unwrap();
    let info = topics.iter().find(|t| t.name == topic).unwrap();
    assert_eq!(info.partitions, 3);
    assert_eq!(info.replication_factor, 1);

    // Produce 30 messages, keyed: same key -> same partition.
    for i in 0..30 {
        let result = client
            .produce(&OutgoingMessage {
                topic: topic.clone(),
                key: Some(format!("key-{}", i % 5)),
                value: format!(r#"{{"index":{i},"kind":"{}"}}"#, if i % 2 == 0 { "even" } else { "odd" }),
                headers: vec![("source".into(), "it".into())],
                partition: None,
            })
            .expect("produce");
        assert!((0..3).contains(&result.partition));
    }
    let a = client
        .produce(&OutgoingMessage {
            topic: topic.clone(),
            key: Some("stable".into()),
            value: "x".into(),
            ..Default::default()
        })
        .unwrap();
    let b = client
        .produce(&OutgoingMessage {
            topic: topic.clone(),
            key: Some("stable".into()),
            value: "y".into(),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(a.partition, b.partition);
    assert_eq!(b.offset, a.offset + 1);

    // Latest messages: at most `count` per partition.
    let (messages, unknown) = client.latest_messages(std::slice::from_ref(&topic), 100).unwrap();
    assert!(unknown.is_empty());
    assert_eq!(messages.len(), 32);
    assert!(messages.windows(2).all(|w| w[0].timestamp <= w[1].timestamp));
    let first = messages.iter().find(|m| m.value.as_deref() == Some(r#"{"index":0,"kind":"even"}"#)).unwrap();
    assert_eq!(first.headers, vec![("source".to_string(), "it".to_string())]);
    let (few, _) = client.latest_messages(std::slice::from_ref(&topic), 2).unwrap();
    assert!(few.len() <= 6);

    // Stats and overview.
    let stats = client.topic_stats(std::slice::from_ref(&topic)).unwrap();
    assert_eq!(stats[&topic].messages, 32);
    let overview = client.topic_overview(&topic).unwrap();
    assert_eq!(overview.total_messages(), 32);
    assert!(overview.partitions.iter().filter(|p| p.high > 0).all(|p| p.first_timestamp.is_some()));

    // Exact message.
    let exact = client.get_message(&topic, a.partition, a.offset).unwrap().unwrap();
    assert_eq!(exact.value.as_deref(), Some("x"));
    assert!(client.get_message(&topic, a.partition, 99_999).unwrap().is_none());

    // Search with pagination.
    let request = SearchRequest {
        topics: vec![topic.clone()],
        text: Some("\"kind\":\"even\"".into()),
        max_results: 10,
        ..Default::default()
    };
    let page1 = client.search(&request, None).unwrap();
    assert_eq!(page1.messages.len(), 10);
    assert!(!page1.exhausted);
    let page2 = client.search(&request, page1.next_cursor.as_deref()).unwrap();
    assert_eq!(page2.messages.len(), 5);
    let regex = SearchRequest {
        topics: vec![topic.clone()],
        text: Some(r#"index":(1|2)\d,"#.into()),
        regex: true,
        max_results: 100,
        ..Default::default()
    };
    assert_eq!(client.search(&regex, None).unwrap().messages.len(), 20);
    let by_key = SearchRequest {
        topics: vec![topic.clone()],
        text: Some("key-3".into()),
        search_in_key: true,
        search_in_value: false,
        max_results: 100,
        ..Default::default()
    };
    assert_eq!(client.search(&by_key, None).unwrap().messages.len(), 6);

    // Live tail receives new messages only.
    let (sender, receiver) = async_channel::unbounded();
    let handle = client.tail(TailTarget::Topics(vec![topic.clone()]), sender);
    std::thread::sleep(Duration::from_secs(2));
    client.produce(&OutgoingMessage { topic: topic.clone(), value: "live!".into(), ..Default::default() }).unwrap();
    let live = wait_for(Duration::from_secs(15), || match receiver.try_recv() {
        Ok(TailEvent::Messages(batch)) => batch.into_iter().find(|m| m.value.as_deref() == Some("live!")),
        _ => None,
    });
    assert!(live.is_some(), "tail did not receive the new message");
    drop(handle);

    // Clear then delete.
    client.clear_topic(&topic).unwrap();
    let (after, _) = client.latest_messages(std::slice::from_ref(&topic), 100).unwrap();
    assert!(after.is_empty());
    client.delete_topic(&topic).unwrap();

    // Producing to an unknown topic auto-creates it when the broker allows it.
    let auto = unique("kafkaui-auto");
    if client.produce(&OutgoingMessage { topic: auto.clone(), value: "{}".into(), ..Default::default() }).is_ok() {
        let _ = client.delete_topic(&auto);
    }
}

#[test]
fn unreachable_broker_gives_readable_error() {
    let error = KafkaClient::connect("127.0.0.1:1").err().expect("must fail");
    assert!(error.to_string().contains("127.0.0.1:1"), "{error}");
}

/// Waits for a tail event matching `predicate`.
fn wait_event(
    receiver: &async_channel::Receiver<TailEvent>,
    timeout: Duration,
    mut predicate: impl FnMut(&TailEvent) -> bool,
) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        match receiver.try_recv() {
            Ok(event) if predicate(&event) => return true,
            Ok(_) => {}
            Err(_) => std::thread::sleep(Duration::from_millis(100)),
        }
    }
    false
}

fn has_value(event: &TailEvent, value: &str) -> bool {
    matches!(event, TailEvent::Messages(messages) if messages.iter().any(|m| m.value.as_deref() == Some(value)))
}

fn send(client: &KafkaClient, topic: &str, key: Option<&str>, value: &str) -> kafkaui_core::Result<i32> {
    client
        .produce(&OutgoingMessage {
            topic: topic.to_string(),
            key: key.map(str::to_string),
            value: value.to_string(),
            ..Default::default()
        })
        .map(|r| r.partition)
}

#[test]
fn keyed_messages_use_the_java_partitioner() {
    let Some(bootstrap) = bootstrap() else {
        return;
    };
    let client = KafkaClient::connect(&bootstrap).expect("connect");
    let topic = unique("kafkaui-keys");
    client.create_topic(&topic, 6, 1, &[]).expect("create topic");
    for i in 0..40 {
        let key = format!("customer-{i}");
        let partition = send(&client, &topic, Some(&key), "{}").expect("produce");
        let expected = ((kafkaui_core::kafka::murmur2(key.as_bytes()) & 0x7fff_ffff) % 6) as i32;
        assert_eq!(partition, expected, "key {key}");
    }
    // "Latest N" returns exactly N records per partition when there are more.
    let (messages, _) = client.latest_messages(std::slice::from_ref(&topic), 2).expect("latest");
    let mut per_partition = std::collections::HashMap::new();
    for message in &messages {
        *per_partition.entry(message.partition).or_insert(0) += 1;
    }
    assert!(per_partition.values().all(|count| *count <= 2), "{per_partition:?}");
    assert!(!messages.is_empty());
    let _ = client.delete_topic(&topic);
}

#[test]
fn tail_reports_a_deleted_topic_and_follows_its_recreation() {
    let Some(bootstrap) = bootstrap() else {
        return;
    };
    let client = Arc::new(KafkaClient::connect(&bootstrap).expect("connect"));
    let topic = unique("kafkaui-recreate");
    client.create_topic(&topic, 1, 1, &[]).expect("create topic");
    wait_for(Duration::from_secs(20), || send(&client, &topic, None, "warmup").ok()).expect("topic ready");

    let (sender, receiver) = async_channel::bounded(64);
    let tail = client.tail(TailTarget::Topics(vec![topic.clone()]), sender);
    std::thread::sleep(Duration::from_secs(2));
    send(&client, &topic, None, "before").expect("produce before");
    assert!(wait_event(&receiver, Duration::from_secs(20), |e| has_value(e, "before")), "message before deletion");

    client.delete_topic(&topic).expect("delete topic");
    assert!(
        wait_event(&receiver, Duration::from_secs(30), |e| {
            matches!(e, TailEvent::Error(message) if message.contains("introuvable"))
        }),
        "missing topic reported"
    );

    // Recreate it (deletion is asynchronous) and publish into the new topic.
    wait_for(Duration::from_secs(60), || client.create_topic(&topic, 1, 1, &[]).ok()).expect("recreate topic");
    wait_for(Duration::from_secs(30), || send(&client, &topic, None, "after").ok()).expect("produce after");
    assert!(wait_event(&receiver, Duration::from_secs(30), |e| has_value(e, "after")), "message after recreation");
    tail.stop();
    let _ = client.delete_topic(&topic);
}
