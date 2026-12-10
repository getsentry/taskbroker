use std::collections::HashMap;
use std::time::{Duration, Instant};

use sentry_arroyo::backends::kafka::config::KafkaConfig;
use sentry_arroyo::backends::kafka::config_blob::ProducerSelector;
use sentry_arroyo::backends::kafka::reload::ReloadConfig;
use sentry_arroyo::backends::kafka::reloading_producer::ReloadingKafkaProducer;
use sentry_arroyo::backends::kafka::types::KafkaPayload;
use sentry_arroyo::backends::{AsyncProducer, ProducerError};
use sentry_arroyo::types::{Topic, TopicOrPartition};

use anyhow::Error;
use rdkafka::ClientConfig;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use tokio::task::JoinHandle;

use super::config_blob;

/// An Arroyo producer with bounded retries when the local queue is full.
pub struct KafkaProducer {
    /// One per topic, so each follows its own entry in the shared Kafka config.
    producers: HashMap<String, ReloadingKafkaProducer>,
    queue_timeout: Duration,
    /// Feeds config blob changes to the producers.
    blob_watcher: Option<JoinHandle<()>>,
}

impl Drop for KafkaProducer {
    fn drop(&mut self) {
        // The watcher holds clones of the producers, which would keep them alive.
        if let Some(watcher) = &self.blob_watcher {
            watcher.abort();
        }
    }
}

impl KafkaProducer {
    pub fn new(
        config: ClientConfig,
        topics: &[&str],
        queue_timeout: Duration,
    ) -> Result<Self, Error> {
        let blob = config_blob::load()?;
        let bootstrap_servers = config
            .get("bootstrap.servers")
            .expect("producer config always sets bootstrap.servers")
            .to_owned();
        let arroyo_config = KafkaConfig::new_producer_config(
            vec![bootstrap_servers],
            Some(config.config_map().clone()),
        );

        let mut producers = HashMap::new();
        for topic in topics {
            let settings = ReloadConfig {
                // Taskbroker sends messages without a key, so their order does not
                // matter. Swap clients right away instead of holding back sends
                // until the old client has drained.
                ignore_key_ordering: true,
                ..ReloadConfig::default()
            };
            let producer = if let Some(blob) = &blob {
                ReloadingKafkaProducer::new(
                    blob,
                    ProducerSelector::new(*topic, "taskbroker"),
                    settings,
                )?
            } else {
                ReloadingKafkaProducer::from_config(
                    arroyo_config.clone(),
                    ProducerSelector::new(*topic, "taskbroker"),
                    settings,
                )?
            };
            producers.insert(topic.to_string(), producer);
        }

        let blob_watcher = blob.map(|initial_blob| {
            let watched: Vec<_> = producers.values().cloned().collect();
            config_blob::watch(initial_blob, move |new_blob| {
                for producer in &watched {
                    // Arroyo reports a blob it rejects and keeps the running config.
                    let _ = producer.push_config(new_blob);
                }
            })
        });

        Ok(Self {
            producers,
            queue_timeout,
            blob_watcher,
        })
    }

    pub fn has_topic(&self, topic: &str) -> bool {
        self.producer(topic).is_some()
    }

    fn producer(&self, topic: &str) -> Option<&ReloadingKafkaProducer> {
        self.producers.get(topic)
    }

    pub async fn send(&self, topic: &str, payload: &[u8]) -> Result<(), ProducerError> {
        let producer = self
            .producer(topic)
            .ok_or_else(|| ProducerError::ProducerFailure {
                error: format!("no producer for topic {topic}"),
            })?;
        let destination = TopicOrPartition::Topic(Topic::new(topic));
        let payload = KafkaPayload::new(None, None, Some(payload.to_vec()));
        let deadline = Instant::now() + self.queue_timeout;

        loop {
            match producer.produce(&destination, payload.clone()).await {
                Err(
                    error @ ProducerError::Kafka(KafkaError::MessageProduction(
                        RDKafkaErrorCode::QueueFull,
                    )),
                ) => {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        return Err(error);
                    }
                    // Keep rdkafka's retry interval without sleeping past the deadline.
                    tokio::time::sleep(remaining.min(Duration::from_millis(100))).await;
                }
                result => return result,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use rdkafka::ClientConfig;
    use rdkafka::error::{KafkaError, RDKafkaErrorCode};

    use sentry_arroyo::backends::kafka::types::KafkaPayload;
    use sentry_arroyo::backends::{AsyncProducer, ProducerError};
    use sentry_arroyo::types::{Topic, TopicOrPartition};

    use super::KafkaProducer;

    #[tokio::test]
    async fn arroyo_retries_queue_full_until_timeout() {
        let mut config = ClientConfig::new();
        config
            .set("bootstrap.servers", "127.0.0.1:1")
            .set("queue.buffering.max.messages", "1")
            .set("message.timeout.ms", "5000");
        let producer = KafkaProducer::new(config, &["test"], Duration::from_millis(20)).unwrap();

        // Fill the queue without polling the delivery future.
        let destination = TopicOrPartition::Topic(Topic::new("test"));
        let _first = producer.producer("test").unwrap().produce(
            &destination,
            KafkaPayload::new(None, None, Some(b"first".to_vec())),
        );

        let started = Instant::now();
        let result = producer.send("test", b"second").await;
        assert!(matches!(
            result,
            Err(ProducerError::Kafka(KafkaError::MessageProduction(
                RDKafkaErrorCode::QueueFull
            )))
        ));
        assert!(started.elapsed() >= Duration::from_millis(20));
    }
}
