//! Reads Arroyo's Kafka config blob, which ops mounts into the pod as the
//! values of the `ops-kafka` sentry-options namespace.

use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Context, Error};
use serde_json::Value;
use tokio::task::JoinHandle;
use tracing::{info, warn};

const BLOB_PATH: &str = "/etc/sentry-options/values/ops-kafka/values.json";

const POLL_INTERVAL: Duration = Duration::from_secs(5);

static ENABLED: AtomicBool = AtomicBool::new(false);

pub fn init() -> Result<(), Error> {
    read(Path::new(BLOB_PATH))?;
    ENABLED.store(true, Ordering::Relaxed);
    info!(
        path = BLOB_PATH,
        "Kafka consumers and producers use the Arroyo config blob"
    );
    Ok(())
}

pub fn load() -> Result<Option<Vec<u8>>, Error> {
    ENABLED
        .load(Ordering::Relaxed)
        .then(|| read(Path::new(BLOB_PATH)))
        .transpose()
}

fn read(path: &Path) -> Result<Vec<u8>, Error> {
    let values = fs::read(path).with_context(|| format!("Could not read {}", path.display()))?;
    let values: Value = serde_json::from_slice(&values)
        .with_context(|| format!("{} is not valid JSON", path.display()))?;
    let blob = values
        .pointer("/options/config_blob")
        .with_context(|| format!("{} has no options.config_blob", path.display()))?;
    Ok(serde_json::to_vec(blob)?)
}

pub fn watch(mut current: Vec<u8>, push: impl Fn(&[u8]) + Send + 'static) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(POLL_INTERVAL);
        loop {
            ticker.tick().await;
            match load() {
                Ok(Some(blob)) if blob != current => {
                    push(&blob);
                    current = blob;
                }
                Ok(_) => {}
                Err(error) => warn!(?error, "Could not reload the Kafka config blob"),
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use std::fs;

    use sentry_arroyo::backends::kafka::config_blob::{ConfigBlob, ProducerSelector};

    use super::read;

    #[test]
    fn test_read_config_blob_from_values_file() {
        // Same content as the `sentry-options-ops-kafka` ConfigMap from ops.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("values.json");
        fs::write(
            &path,
            r#"{"options": {"config_blob": {
                "clusters": {"small": {"config": {"bootstrap.servers": "127.0.0.1:1"}}},
                "topics": {"taskworker": {"physical_topics": [{"cluster": "small"}]}}
            }}}"#,
        )
        .unwrap();
        let blob = ConfigBlob::parse(&read(&path).unwrap()).unwrap();

        let resolved = blob
            .producer_config(&ProducerSelector::new("taskworker", "taskbroker"))
            .unwrap();
        assert_eq!(
            resolved
                .config
                .get_config_value("bootstrap.servers")
                .unwrap(),
            "127.0.0.1:1"
        );
        // Only the topics the blob lists resolve.
        assert!(
            blob.producer_config(&ProducerSelector::new("unknown", "taskbroker"))
                .is_err()
        );

        fs::write(&path, r#"{"options": {}}"#).unwrap();
        assert!(read(&path).is_err());
    }
}
