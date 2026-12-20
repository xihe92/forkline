//! `[[kafka]]` in `server.toml`: one consumer-group member per section.

use std::collections::BTreeMap;

use serde::Deserialize;

/// How records of one partition may overlap.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Ordering {
    /// One record of a partition at a time, in offset order.
    #[default]
    Partition,
    /// One record per key at a time, in offset order per key; different keys
    /// of a partition run in parallel.
    Key,
    /// Up to `max_in_flight` records of a partition at once, in any order.
    None,
}

/// How a failed run is retried.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, default)]
pub struct Retry {
    /// Tries in all, the first included.
    pub attempts: u32,
    /// Pause before the first retry; it doubles each retry after.
    pub backoff_ms: u64,
    /// The longest pause.
    pub max_backoff_ms: u64,
}

impl Default for Retry {
    fn default() -> Self {
        Self { attempts: 3, backoff_ms: 200, max_backoff_ms: 5000 }
    }
}

impl Retry {
    /// The pause before retry number `retry` (1 for the first retry).
    pub fn backoff(&self, retry: u32) -> std::time::Duration {
        let doubled = self.backoff_ms.saturating_mul(1u64 << retry.saturating_sub(1).min(32));
        std::time::Duration::from_millis(doubled.min(self.max_backoff_ms))
    }
}

/// Batch mode: run each route's plan once per batch of records.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Batch {
    /// The most records in one batch.
    pub max_records: usize,
    /// How long a batch may wait for more records after its first.
    pub max_wait_ms: u64,
}

/// One `[[kafka]]` section.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KafkaSourceConfig {
    /// Bootstrap brokers, `host:port,host:port`.
    pub brokers: String,
    /// Consumer group.
    pub group: String,
    /// Topic to plan.
    pub routes: BTreeMap<String, String>,
    /// Consumers (group members) this process runs for the section, each
    /// with its own connections, fetching and group thread (default 1). One
    /// already runs every partition it owns in parallel; more help only when
    /// fetching is the limit, and each is one more member in rebalances.
    #[serde(default = "default_consumers")]
    pub consumers: usize,
    /// How records of one partition may overlap.
    #[serde(default)]
    pub ordering: Ordering,
    /// Records fetched but not finished, per partition, before it is paused.
    #[serde(default = "default_max_in_flight")]
    pub max_in_flight: usize,
    /// How often finished offsets are committed.
    #[serde(default = "default_commit_interval_ms")]
    pub commit_interval_ms: u64,
    /// How a failed run is retried.
    #[serde(default)]
    pub retry: Retry,
    /// Where records go after their last failed attempt; without it, the
    /// partition stops.
    #[serde(default)]
    pub dead_letter: Option<String>,
    /// Batch mode: one plan run per batch of records.
    #[serde(default)]
    pub batch: Option<Batch>,
    /// More librdkafka consumer settings, passed as they are.
    #[serde(default)]
    pub client: BTreeMap<String, String>,
}

fn default_consumers() -> usize {
    1
}

fn default_max_in_flight() -> usize {
    256
}

fn default_commit_interval_ms() -> u64 {
    1000
}

/// librdkafka settings Forkline sets itself: offsets are committed only
/// after a record finished, and a rebalance moves only partitions that
/// change owner.
pub(crate) const RESERVED: [&str; 5] = [
    "bootstrap.servers",
    "group.id",
    "enable.auto.commit",
    "enable.auto.offset.store",
    "partition.assignment.strategy",
];

impl KafkaSourceConfig {
    /// Every `[[kafka]]` section of a `server.toml`.
    pub fn parse_all(section: &toml::Value) -> Result<Vec<Self>, Vec<String>> {
        let toml::Value::Array(items) = section else {
            return Err(vec!["write each source as a `[[kafka]]` table".into()]);
        };
        let mut out = Vec::new();
        let mut problems = Vec::new();
        for (i, item) in items.iter().enumerate() {
            match item.clone().try_into::<Self>() {
                Ok(config) => out.push(config),
                Err(e) => problems.push(format!("source {}: {}", i + 1, e.to_string().trim())),
            }
        }
        if problems.is_empty() { Ok(out) } else { Err(problems) }
    }

    /// Settings problems that need no broker and no plans.
    pub fn problems(&self) -> Vec<String> {
        let mut problems = Vec::new();
        let at = format!("group `{}`", self.group);
        if self.brokers.trim().is_empty() {
            problems.push(format!("{at}: `brokers` is empty"));
        }
        if self.group.trim().is_empty() {
            problems.push("`group` is empty".to_owned());
        }
        if self.routes.is_empty() {
            problems.push(format!("{at}: `routes` names no topic"));
        }
        if self.consumers == 0 {
            problems.push(format!("{at}: `consumers` must be at least 1"));
        }
        if self.max_in_flight == 0 {
            problems.push(format!("{at}: `max_in_flight` must be at least 1"));
        }
        if self.commit_interval_ms == 0 {
            problems.push(format!("{at}: `commit_interval_ms` must be at least 1"));
        }
        if self.retry.attempts == 0 {
            problems.push(format!("{at}: `retry.attempts` counts the first try, so it must be at least 1"));
        }
        if self.retry.backoff_ms > self.retry.max_backoff_ms {
            problems.push(format!("{at}: `retry.backoff_ms` is longer than `retry.max_backoff_ms`"));
        }
        if let Some(b) = self.batch
            && (b.max_records == 0 || b.max_wait_ms == 0)
        {
            problems.push(format!("{at}: `batch.max_records` and `batch.max_wait_ms` must be at least 1"));
        }
        if let Some(dlq) = &self.dead_letter
            && self.routes.contains_key(dlq)
        {
            problems.push(format!("{at}: the dead-letter topic `{dlq}` is also routed, so failures would loop"));
        }
        for key in self.client.keys() {
            if RESERVED.contains(&key.as_str()) {
                problems.push(format!("{at}: `client.{key}` is set by Forkline"));
            }
        }
        problems
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    fn parse(text: &str) -> Result<Vec<KafkaSourceConfig>, Vec<String>> {
        let table: toml::Table = toml::from_str(text).unwrap();
        KafkaSourceConfig::parse_all(&table["kafka"])
    }

    #[test]
    fn defaults_and_problems() {
        let all = parse("[[kafka]]\nbrokers = \"b:9092\"\ngroup = \"g\"\nroutes = { orders = \"p\" }\n").unwrap();
        let c = &all[0];
        assert_eq!((c.consumers, c.ordering, c.max_in_flight), (1, Ordering::Partition, 256));
        assert_eq!(c.commit_interval_ms, 1000);
        assert_eq!(c.retry, Retry { attempts: 3, backoff_ms: 200, max_backoff_ms: 5000 });
        assert!(c.problems().is_empty());

        let all = parse(
            "[[kafka]]\nbrokers = \"\"\ngroup = \"g\"\nroutes = { orders = \"p\" }\nmax_in_flight = 0\nconsumers = 0\n\
             retry = { attempts = 0, backoff_ms = 9, max_backoff_ms = 1 }\ndead_letter = \"orders\"\n\
             client = { \"group.id\" = \"x\" }\n",
        )
        .unwrap();
        let p = all[0].problems();
        for want in [
            "`brokers` is empty",
            "`consumers`",
            "`max_in_flight`",
            "`retry.attempts`",
            "longer than",
            "would loop",
            "`client.group.id`",
        ] {
            assert!(p.iter().any(|m| m.contains(want)), "{want}: {p:?}");
        }
        let e = parse("[[kafka]]\nbrokers = \"b\"\ngroup = \"g\"\nroutes = {}\ncolour = 1\n").unwrap_err();
        assert!(e[0].contains("colour"), "{e:?}");
    }

    #[test]
    fn backoff_doubles_up_to_the_limit() {
        let r = Retry { attempts: 9, backoff_ms: 100, max_backoff_ms: 1000 };
        let ms: Vec<u128> = (1..=6).map(|n| r.backoff(n).as_millis()).collect();
        assert_eq!(ms, [100, 200, 400, 800, 1000, 1000]);
    }
}
