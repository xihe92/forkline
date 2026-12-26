//! The Kafka soak's load and its check.
//!
//! ```sh
//! kafka-load produce <brokers> <topic> <records_per_second> <seconds> [value]   # prints how many it sent
//! kafka-load lag <brokers> <group> <topic>                             # prints the group's lag
//! ```

use std::process::ExitCode;
use std::time::{Duration, Instant};

use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::producer::{BaseRecord, DefaultProducerContext, Producer, ThreadedProducer};
use rdkafka::{ClientConfig, Offset, TopicPartitionList};

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().collect();
    let result = match args.get(1).map(String::as_str) {
        Some("produce") if args.len() == 6 || args.len() == 7 => {
            produce(&args[2], &args[3], &args[4], &args[5], args.get(6).map(String::as_str))
        }
        Some("lag") if args.len() == 5 => lag(&args[2], &args[3], &args[4]),
        _ => {
            Err("usage: kafka-load produce <brokers> <topic> <rate> <seconds> [value] | lag <brokers> <group> <topic>"
                .into())
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

/// Send `rate` records a second for `seconds`, each `value` (200 bytes of
/// `x` without one), then print how many the broker acknowledged.
fn produce(brokers: &str, topic: &str, rate: &str, seconds: &str, value: Option<&str>) -> Result<(), String> {
    let rate: u64 = rate.parse().map_err(|e| format!("rate: {e}"))?;
    let seconds: u64 = seconds.parse().map_err(|e| format!("seconds: {e}"))?;
    let producer: ThreadedProducer<DefaultProducerContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("linger.ms", "5")
        .create()
        .map_err(|e| e.to_string())?;
    let value = value.map_or_else(|| vec![b'x'; 200], |v| v.as_bytes().to_vec());
    let start = Instant::now();
    let mut sent = 0u64;
    while start.elapsed() < Duration::from_secs(seconds) {
        // Keep to the rate: catch up to where the clock says we should be.
        let due = (start.elapsed().as_secs_f64() * rate as f64) as u64;
        while sent < due {
            let key = (sent % 1000).to_string();
            match producer.send(BaseRecord::to(topic).key(&key).payload(&value)) {
                Ok(()) => sent += 1,
                Err((e, _)) => {
                    eprintln!("send failed: {e}; waiting");
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    producer.flush(Duration::from_secs(60)).map_err(|e| e.to_string())?;
    println!("{sent}");
    Ok(())
}

/// Print the group's lag on `topic`: the sum over partitions of the high
/// watermark less the committed offset.
fn lag(brokers: &str, group: &str, topic: &str) -> Result<(), String> {
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("group.id", group)
        .create()
        .map_err(|e| e.to_string())?;
    let metadata = consumer.fetch_metadata(Some(topic), Duration::from_secs(10)).map_err(|e| e.to_string())?;
    let partitions: Vec<i32> = metadata.topics().iter().flat_map(|t| t.partitions().iter().map(|p| p.id())).collect();
    let mut tpl = TopicPartitionList::new();
    for &p in &partitions {
        tpl.add_partition(topic, p);
    }
    let committed = consumer.committed_offsets(tpl, Duration::from_secs(10)).map_err(|e| e.to_string())?;
    let mut total = 0i64;
    for &p in &partitions {
        let (_, high) = consumer.fetch_watermarks(topic, p, Duration::from_secs(10)).map_err(|e| e.to_string())?;
        let done = match committed.find_partition(topic, p).map(|e| e.offset()) {
            Some(Offset::Offset(o)) => o,
            _ => 0,
        };
        total += (high - done).max(0);
    }
    println!("{total}");
    Ok(())
}
