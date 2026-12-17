use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap};
use std::str::FromStr;
use std::sync::RwLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use sqlx::ConnectOptions;
use sqlx::pool::PoolConnection;
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions, PgRow};
use sqlx::{FromRow, Pool, Postgres, QueryBuilder, Row, Transaction};

use anyhow::{Error, Result, anyhow};
use async_backtrace::framed;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use prost::Message;
use sentry_protos::taskbroker::v1::{OnAttemptsExceeded, TaskActivation};
use tracing::{instrument, warn};
use uuid::Uuid;

use crate::config::Config;
use crate::config::store::StoreConfig;
use crate::killswitch::KillswitchSelector;
use crate::push::compute_claim_duration_ms;
use crate::store::activation::{Activation, ActivationStatus};
use crate::store::retry::retry_query;
use crate::store::traits::ActivationStore;
use crate::store::types::{BucketRange, Claim, DepthCounts, FailedTasksForwarder, TopicPartition};

/// Run migrations.
pub async fn migrate(config: &StoreConfig) -> Result<()> {
    let mut conn_opts = PgConnectOptions::new()
        .username(&config.pg.ddl_username)
        .password(&config.pg.ddl_password)
        .host(&config.pg.host)
        .port(config.pg.port);

    if let Some(extra_query_params) = config.pg.query_params.as_ref() {
        let url = conn_opts.to_url_lossy();
        let new_url =
            url.as_ref().split('?').next().unwrap().to_string() + "?" + extra_query_params;
        conn_opts = PgConnectOptions::from_str(&new_url).unwrap();
    }

    let default_pool =
        create_default_postgres_pool(&conn_opts, &config.pg.default_database_name).await?;

    // Create the database if it doesn't exist
    let row: (bool,) =
        sqlx::query_as("SELECT EXISTS ( SELECT 1 FROM pg_catalog.pg_database WHERE datname = $1 )")
            .bind(&config.pg.database_name)
            .fetch_one(&default_pool)
            .await?;

    if !row.0 {
        // `CREATE DATABASE` does not accept bind parameters for the database
        // name. but this is not a critical SQL injection as the database name is not untrusted
        // user input. nevertheless, let's validate DB identifiers to prevent the worst.
        if !config
            .pg
            .database_name
            .chars()
            .all(|c| matches!(c, 'a'..='z' | 'A'..='Z' | '0'..='9' | '_'))
        {
            return Err(anyhow!(
                "invalid database_name {:?}: only ASCII alphanumerics and underscores are allowed",
                config.pg.database_name
            ));
        }

        println!("Creating database {}", config.pg.database_name);
        sqlx::query(format!("CREATE DATABASE {}", config.pg.database_name).as_str())
            .execute(&default_pool)
            .await?;
    }

    default_pool.close().await;

    let migration_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(conn_opts.database(&config.pg.database_name))
        .await?;

    println!("Running migrations on database");
    sqlx::migrate!("./migrations/postgres")
        .run(&migration_pool)
        .await?;

    migration_pool.close().await;

    Ok(())
}

// Explicit columns instead of `*` so cached prepared statements survive migrations that add columns.
const RETURNING_COLUMNS: &str = " RETURNING inflight_taskactivations.id, activation, topic, partition,
    kafka_offset AS offset, added_at, received_at, processing_attempts, expires_at, delay_until,
    processing_deadline_duration, processing_deadline, claim_expires_at, heartbeat, heartbeat_deadline,
    status, at_most_once, application, namespace, taskname, on_attempts_exceeded, bucket";

/// Database representation of an [`Activation`], used for both reads and
/// writes.
///
/// On the write path it is built with `TableRow::from(&Activation)` and
/// borrows the activation's strings and payload, so storing a batch does not
/// copy it. On the read path sqlx decodes a fully owned `TableRow<'static>`,
/// which is converted into an [`Activation`] without further copies.
#[derive(Debug)]
struct TableRow<'a> {
    pub id: Cow<'a, str>,
    pub activation: Cow<'a, [u8]>,
    pub topic: Cow<'a, str>,
    pub partition: i32,
    pub offset: i64,
    pub added_at: DateTime<Utc>,
    pub received_at: DateTime<Utc>,
    pub processing_attempts: i32,
    pub expires_at: Option<DateTime<Utc>>,
    pub delay_until: Option<DateTime<Utc>>,
    pub processing_deadline_duration: i32,
    pub processing_deadline: Option<DateTime<Utc>>,
    pub claim_expires_at: Option<DateTime<Utc>>,
    pub heartbeat: Option<i32>,
    pub heartbeat_deadline: Option<DateTime<Utc>>,
    pub status: Cow<'a, str>,
    pub at_most_once: bool,
    pub application: Cow<'a, str>,
    pub namespace: Cow<'a, str>,
    pub taskname: Cow<'a, str>,
    pub on_attempts_exceeded: OnAttemptsExceeded,
    pub bucket: i16,
}

impl<'a> From<&'a Activation> for TableRow<'a> {
    fn from(value: &'a Activation) -> Self {
        Self {
            id: Cow::Borrowed(&value.id),
            activation: Cow::Borrowed(&value.activation),
            topic: Cow::Borrowed(&value.topic),
            partition: value.partition,
            offset: value.offset,
            added_at: value.added_at,
            received_at: value.received_at,
            processing_attempts: value.processing_attempts,
            expires_at: value.expires_at,
            delay_until: value.delay_until,
            processing_deadline_duration: value.processing_deadline_duration,
            processing_deadline: value.processing_deadline,
            claim_expires_at: value.claim_expires_at,
            heartbeat: value.heartbeat,
            heartbeat_deadline: value.heartbeat_deadline,
            status: Cow::Owned(value.status.to_string()),
            at_most_once: value.at_most_once,
            application: Cow::Borrowed(&value.application),
            namespace: Cow::Borrowed(&value.namespace),
            taskname: Cow::Borrowed(&value.taskname),
            on_attempts_exceeded: value.on_attempts_exceeded,
            bucket: value.bucket,
        }
    }
}

impl From<TableRow<'_>> for Activation {
    fn from(value: TableRow<'_>) -> Self {
        // On the read path we're using TableRow<'static>, which already has
        // owned strings inside. Therefore into_owned() does nothing.
        Self {
            id: value.id.into_owned(),
            activation: value.activation.into_owned(),
            status: ActivationStatus::from_str(&value.status).unwrap(),
            topic: value.topic.into_owned(),
            partition: value.partition,
            offset: value.offset,
            added_at: value.added_at,
            received_at: value.received_at,
            processing_attempts: value.processing_attempts,
            processing_deadline_duration: value.processing_deadline_duration,
            expires_at: value.expires_at,
            delay_until: value.delay_until,
            processing_deadline: value.processing_deadline,
            claim_expires_at: value.claim_expires_at,
            heartbeat: value.heartbeat,
            heartbeat_deadline: value.heartbeat_deadline,
            at_most_once: value.at_most_once,
            application: value.application.into_owned(),
            namespace: value.namespace.into_owned(),
            taskname: value.taskname.into_owned(),
            on_attempts_exceeded: value.on_attempts_exceeded,
            bucket: value.bucket,
        }
    }
}

/// Decode an owned row. Hand-written rather than derived because the derive
/// would bind the struct's lifetime parameter to the row's, which
/// `query_as`/`fetch_all` (which drop the row) cannot express.
impl FromRow<'_, PgRow> for TableRow<'static> {
    fn from_row(row: &PgRow) -> Result<Self, sqlx::Error> {
        Ok(Self {
            id: Cow::Owned(row.try_get::<String, _>("id")?),
            activation: Cow::Owned(row.try_get::<Vec<u8>, _>("activation")?),
            topic: Cow::Owned(row.try_get::<String, _>("topic")?),
            partition: row.try_get("partition")?,
            offset: row.try_get("offset")?,
            added_at: row.try_get("added_at")?,
            received_at: row.try_get("received_at")?,
            processing_attempts: row.try_get("processing_attempts")?,
            expires_at: row.try_get("expires_at")?,
            delay_until: row.try_get("delay_until")?,
            processing_deadline_duration: row.try_get("processing_deadline_duration")?,
            processing_deadline: row.try_get("processing_deadline")?,
            claim_expires_at: row.try_get("claim_expires_at")?,
            heartbeat: row.try_get("heartbeat")?,
            heartbeat_deadline: row.try_get("heartbeat_deadline")?,
            status: Cow::Owned(row.try_get::<String, _>("status")?),
            at_most_once: row.try_get("at_most_once")?,
            application: Cow::Owned(row.try_get::<String, _>("application")?),
            namespace: Cow::Owned(row.try_get::<String, _>("namespace")?),
            taskname: Cow::Owned(row.try_get::<String, _>("taskname")?),
            on_attempts_exceeded: row
                .try_get::<i32, _>("on_attempts_exceeded")?
                .try_into()
                .map_err(|err| sqlx::Error::ColumnDecode {
                    index: "on_attempts_exceeded".into(),
                    source: Box::new(err),
                })?,
            bucket: row.try_get("bucket")?,
        })
    }
}

#[framed]
pub async fn create_postgres_pool(
    connection: &PgConnectOptions,
    database_name: &str,
) -> Result<(Pool<Postgres>, Pool<Postgres>), Error> {
    let conn_opts = connection.clone().database(database_name);
    let read_pool = PgPoolOptions::new()
        .max_connections(64)
        .connect_with(conn_opts.clone())
        .await?;

    let write_pool = PgPoolOptions::new()
        .max_connections(64)
        .connect_with(conn_opts)
        .await?;
    Ok((read_pool, write_pool))
}

#[framed]
pub async fn create_default_postgres_pool(
    connection: &PgConnectOptions,
    default_database_name: &str,
) -> Result<Pool<Postgres>, Error> {
    let conn_opts = connection.clone().database(default_database_name);
    let default_pool = PgPoolOptions::new()
        .max_connections(64)
        .connect_with(conn_opts)
        .await?;
    Ok(default_pool)
}

pub struct PostgresStore {
    connection: PgConnectOptions,
    read_pool: PgPool,
    write_pool: PgPool,
    config: StoreConfig,
    /// (topic, partition) pairs assigned to this broker. Contention queries
    /// filter by these pairs across all assigned topics.
    partitions: RwLock<BTreeSet<TopicPartition>>,
    claim_duration_ms: u64,
}

impl PostgresStore {
    #[framed]
    async fn acquire_write_conn_metric(
        &self,
        caller: &'static str,
    ) -> Result<PoolConnection<Postgres>, Error> {
        let start = Instant::now();
        let conn = self.write_pool.acquire().await?;
        metrics::histogram!("postgres.write.acquire_conn", "fn" => caller, "mode" => "conn")
            .record(start.elapsed());
        Ok(conn)
    }

    #[framed]
    async fn begin_write_tx_metric(
        &self,
        caller: &'static str,
    ) -> Result<Transaction<'_, Postgres>, Error> {
        let start = Instant::now();
        let tx = self.write_pool.begin().await?;
        metrics::histogram!("postgres.write.acquire_conn", "fn" => caller, "mode" => "begin")
            .record(start.elapsed());
        Ok(tx)
    }

    #[framed]
    pub async fn new(config: &Config) -> Result<Self, Error> {
        let mut connection = PgConnectOptions::new()
            .username(&config.store.pg.username)
            .password(&config.store.pg.password)
            .host(&config.store.pg.host)
            .port(config.store.pg.port);

        if let Some(extra_query_params) = config.store.pg.query_params.as_ref() {
            let url = connection.to_url_lossy();
            let new_url =
                url.as_ref().split('?').next().unwrap().to_string() + "?" + extra_query_params;
            connection = PgConnectOptions::from_str(&new_url).unwrap();
        }

        let (read_pool, write_pool) =
            create_postgres_pool(&connection, &config.store.pg.database_name).await?;

        Ok(Self {
            connection,
            read_pool,
            write_pool,
            config: config.store.clone(),
            partitions: RwLock::new(BTreeSet::new()),
            claim_duration_ms: compute_claim_duration_ms(config),
        })
    }

    /// Restrict a query to the (topic, partition) pairs this broker owns.
    ///
    /// rows older than `contention_drain_age_sec` bypass the filter so any broker can drain
    /// orphaned activations (left by rebalances or topic/partition moves). This only affects
    /// contention, not correctness.
    ///
    /// With no partitions assigned (e.g. before the first rebalance) the query is
    /// left unfiltered.
    fn add_partition_condition(
        &self,
        query_builder: &mut QueryBuilder<Postgres>,
        first_condition: bool,
    ) {
        let partitions = self.partitions.read().unwrap();
        if partitions.is_empty() {
            return;
        }

        let condition = if first_condition { "WHERE" } else { "AND" };
        query_builder.push(" ");
        query_builder.push(condition);
        query_builder.push(" ((topic, partition) IN (");
        let mut first = true;
        for tp in partitions.iter() {
            if !first {
                query_builder.push(", ");
            }
            first = false;
            query_builder.push("(");
            query_builder.push_bind(tp.topic.clone());
            query_builder.push(", ");
            query_builder.push_bind(tp.partition);
            query_builder.push(")");
        }
        query_builder.push(") OR added_at < ");
        let drain_cutoff =
            Utc::now() - chrono::Duration::seconds(self.config.contention_drain_age_sec as i64);
        query_builder.push_bind(drain_cutoff);
        query_builder.push(")");
    }

    /// Return every row still claimed under `token` to pending.
    pub(crate) async fn release_claim_token(&self, token: &str) -> Result<u64, Error> {
        let mut conn = self
            .acquire_write_conn_metric("release_claim_token")
            .await?;

        let released = sqlx::query(
            "UPDATE inflight_taskactivations
             SET claim_expires_at = null,
                 status = $1
             WHERE status = $2
                 AND claim_token = $3",
        )
        .bind(ActivationStatus::Pending.to_string())
        .bind(ActivationStatus::Claimed.to_string())
        .bind(token)
        .execute(&mut *conn)
        .await?
        .rows_affected();

        metrics::counter!("store.release_claim_token").increment(released);

        Ok(released)
    }
}

#[async_trait]
impl ActivationStore for PostgresStore {
    /// Trigger incremental vacuum to reclaim free pages in the database.
    /// Depending on config data, will either vacuum a set number of
    /// pages or attempt to reclaim all free pages.
    #[instrument(skip_all)]
    #[framed]
    async fn vacuum_db(&self) -> Result<(), Error> {
        // TODO: Remove
        Ok(())
    }

    /// Perform a full vacuum on the database.
    #[framed]
    async fn full_vacuum_db(&self) -> Result<(), Error> {
        // TODO: Remove
        Ok(())
    }

    /// Get the size of the database in bytes based on SQLite metadata queries.
    #[framed]
    async fn db_size(&self) -> Result<u64, Error> {
        let row_result: (i64,) = retry_query(&self.config.retry, "db_size", || async {
            Ok(sqlx::query_as("SELECT pg_database_size($1) as size")
                .bind(&self.config.pg.database_name)
                .fetch_one(&self.read_pool)
                .await?)
        })
        .await?;
        if row_result.0 < 0 {
            return Ok(0);
        }
        Ok(row_result.0 as u64)
    }

    /// Get an activation by id. Primarily used for testing
    #[framed]
    async fn get_by_id(&self, id: &str) -> Result<Option<Activation>, Error> {
        let row_result: Option<TableRow> = retry_query(&self.config.retry, "get_by_id", || async {
            Ok(sqlx::query_as(
                "
                    SELECT id,
                        activation,
                        topic,
                        partition,
                        kafka_offset AS offset,
                        added_at,
                        received_at,
                        processing_attempts,
                        expires_at,
                        delay_until,
                        processing_deadline_duration,
                        processing_deadline,
                        claim_expires_at,
                        heartbeat,
                        heartbeat_deadline,
                        status,
                        at_most_once,
                        application,
                        namespace,
                        taskname,
                        on_attempts_exceeded,
                        bucket
                    FROM inflight_taskactivations
                    WHERE id = $1
                    ",
            )
            .bind(id)
            .fetch_optional(&self.read_pool)
            .await?)
        })
        .await?;

        let Some(row) = row_result else {
            return Ok(None);
        };

        Ok(Some(row.into()))
    }

    fn assign_partitions(&self, partitions: &mut dyn Iterator<Item = TopicPartition>) {
        self.partitions.write().unwrap().extend(partitions);
    }

    fn revoke_partitions(&self, partitions: &mut dyn Iterator<Item = TopicPartition>) {
        let mut write_guard = self.partitions.write().unwrap();
        for tp in partitions {
            write_guard.remove(&tp);
        }
    }

    fn owns_partition(&self, partition: &TopicPartition) -> bool {
        self.partitions.read().unwrap().contains(partition)
    }

    #[instrument(skip_all)]
    #[framed]
    async fn store(&self, batch: &[Activation]) -> Result<u64, Error> {
        if batch.is_empty() {
            return Ok(0);
        }

        retry_query(&self.config.retry, "store", || async {
            let mut query_builder = QueryBuilder::<Postgres>::new(
                "
                INSERT INTO inflight_taskactivations
                    (
                        id,
                        activation,
                        topic,
                        partition,
                        kafka_offset,
                        added_at,
                        received_at,
                        processing_attempts,
                        expires_at,
                        delay_until,
                        processing_deadline_duration,
                        processing_deadline,
                        claim_expires_at,
                        heartbeat,
                        heartbeat_deadline,
                        status,
                        at_most_once,
                        application,
                        namespace,
                        taskname,
                        on_attempts_exceeded,
                        bucket
                    )
                ",
            );
            let query = query_builder
                .push_values(batch.iter().map(TableRow::from), |mut b, row| {
                    b.push_bind(row.id);
                    // Cow<[u8]> has no Encode impl, so bind the variants directly.
                    match row.activation {
                        Cow::Borrowed(bytes) => b.push_bind(bytes),
                        Cow::Owned(bytes) => b.push_bind(bytes),
                    };
                    b.push_bind(row.topic);
                    b.push_bind(row.partition);
                    b.push_bind(row.offset);
                    b.push_bind(row.added_at);
                    b.push_bind(row.received_at);
                    b.push_bind(row.processing_attempts);
                    b.push_bind(row.expires_at);
                    b.push_bind(row.delay_until);
                    b.push_bind(row.processing_deadline_duration);
                    if let Some(deadline) = row.processing_deadline {
                        b.push_bind(deadline);
                    } else {
                        b.push("null");
                    }
                    if let Some(exp) = row.claim_expires_at {
                        b.push_bind(exp);
                    } else {
                        b.push("null");
                    }
                    b.push_bind(row.heartbeat);
                    b.push_bind(row.heartbeat_deadline);
                    b.push_bind(row.status);
                    b.push_bind(row.at_most_once);
                    b.push_bind(row.application);
                    b.push_bind(row.namespace);
                    b.push_bind(row.taskname);
                    b.push_bind(row.on_attempts_exceeded as i32);
                    b.push_bind(row.bucket);
                })
                .push(" ON CONFLICT(id) DO NOTHING")
                .build();

            let mut conn = self.acquire_write_conn_metric("store").await?;
            let result = query.execute(&mut *conn).await?;

            Ok(result.rows_affected())
        })
        .await
    }

    #[instrument(skip_all)]
    #[framed]
    async fn claim_activations(
        &self,
        application: Option<&str>,
        namespaces: Option<&[String]>,
        limit: Option<i32>,
        bucket: Option<BucketRange>,
        mark_processing: bool,
    ) -> Result<Vec<Activation>, Error> {
        let grace_period = self.config.processing_deadline_grace_sec;
        let claim_duration_ms = self.claim_duration_ms as i64;

        // An I/O error can reach us after Postgres has committed the claim. The rows are then
        // claimed, but we never see them, and the retry claims a different batch. Tagging every
        // attempt's rows with one token for this call lets each retry first return any rows a
        // lost attempt claimed instead of leaving them to wait out the lease.
        let token = (!mark_processing).then(|| Uuid::new_v4().to_string());
        let attempted = AtomicBool::new(false);

        let result = retry_query(&self.config.retry, "claim_activations", || async {
            if let Some(token) = &token
                && attempted.swap(true, Ordering::Relaxed)
            {
                self.release_claim_token(token).await?;
            }

            let now = Utc::now();

            let mut query_builder = QueryBuilder::<Postgres>::new(
                "WITH selected_activations AS (
                    SELECT id
                    FROM inflight_taskactivations
                    WHERE status = ",
            );
            query_builder.push_bind(ActivationStatus::Pending.to_string());
            query_builder.push(" AND (expires_at IS NULL OR expires_at > ");
            query_builder.push_bind(now);
            query_builder.push(")");

            self.add_partition_condition(&mut query_builder, false);

            // Handle application & namespace filtering
            if let Some(value) = application {
                query_builder.push(" AND application =");
                query_builder.push_bind(value);
            }
            if let Some(namespaces) = namespaces
                && !namespaces.is_empty()
            {
                query_builder.push(" AND namespace IN (");
                let mut separated = query_builder.separated(", ");
                for namespace in namespaces.iter() {
                    separated.push_bind(namespace);
                }
                query_builder.push(")");
            }

            if let Some((min, max)) = bucket {
                query_builder.push(" AND bucket >= ");
                query_builder.push_bind(min);

                query_builder.push(" AND bucket <= ");
                query_builder.push_bind(max);
            }

            query_builder.push(" ORDER BY added_at");
            if let Some(limit) = limit {
                query_builder.push(" LIMIT ");
                query_builder.push_bind(limit);
            }
            query_builder.push(" FOR UPDATE SKIP LOCKED)");

            if mark_processing {
                query_builder.push(format!(
                    "UPDATE inflight_taskactivations
                     SET processing_deadline = now() + (processing_deadline_duration * interval '1 second') + (interval '{grace_period} seconds'),
                        heartbeat_deadline = now() + (heartbeat * interval '1 second'),
                         claim_expires_at = NULL,
                         status = "
                ));

                query_builder.push_bind(ActivationStatus::Processing.to_string());
            } else {
                query_builder.push(format!(
                    "UPDATE inflight_taskactivations
                     SET claim_expires_at = now() + ({claim_duration_ms} * interval '1 millisecond'),
                         claim_token = "
                ));
                query_builder.push_bind(&token);
                query_builder.push(
                    ",
                         processing_deadline = NULL,
                         status = ",
                );

                query_builder.push_bind(ActivationStatus::Claimed.to_string());
            }

            query_builder.push(" FROM selected_activations ");
            query_builder.push(" WHERE inflight_taskactivations.id = selected_activations.id");
            query_builder.push(RETURNING_COLUMNS);

            let mut conn = self.acquire_write_conn_metric("claim_activations").await?;
            let rows: Vec<TableRow> = query_builder
                .build_query_as::<TableRow>()
                .fetch_all(&mut *conn)
                .await?;

            Ok(rows.into_iter().map(|row| row.into()).collect())
        })
        .await;

        // The last attempt may also have committed before failing
        if result.is_err()
            && let Some(token) = &token
            && let Err(e) = self.release_claim_token(token).await
        {
            warn!(
                error = ?e,
                "Failed to release claims from a failed claim, they will wait for their lease to expire"
            );
        }

        result
    }

    #[instrument(skip_all)]
    #[framed]
    async fn mark_activation_processing(&self, id: &str) -> Result<(), Error> {
        let grace_period = self.config.processing_deadline_grace_sec;

        retry_query(
            &self.config.retry,
            "mark_activation_processing",
            || async {
                let mut conn = self
                    .acquire_write_conn_metric("mark_activation_processing")
                    .await?;

                let result = sqlx::query(&format!(
                    "WITH selected AS (
                        SELECT id FROM inflight_taskactivations
                        WHERE id = $2 AND status = $3
                        FOR UPDATE SKIP LOCKED
                    )
                    UPDATE inflight_taskactivations SET
                        status = $1,
                        processing_deadline = now() + (processing_deadline_duration * interval '1 second') + (interval '{grace_period} seconds'),
                        heartbeat_deadline = now() + (heartbeat * interval '1 second'),
                        claim_expires_at = NULL
                    FROM selected
                    WHERE inflight_taskactivations.id = selected.id",
                ))
                .bind(ActivationStatus::Processing.to_string())
                .bind(id)
                .bind(ActivationStatus::Claimed.to_string())
                .execute(&mut *conn)
                .await?;

                if result.rows_affected() == 0 {
                    metrics::counter!("push.mark_activation_processing", "result" => "not_found")
                        .increment(1);

                    warn!(
                        task_id = %id,
                        "Activation could not be marked as processing, it may be missing or its status may have already changed"
                    );
                } else {
                    metrics::counter!("push.mark_activation_processing", "result" => "ok")
                        .increment(1);
                }

                Ok(())
            },
        )
        .await
    }

    #[instrument(skip_all)]
    #[framed]
    async fn mark_processing_batch(&self, ids: &[String]) -> Result<u64, Error> {
        if ids.is_empty() {
            return Ok(0);
        }

        let grace_period = self.config.processing_deadline_grace_sec;
        retry_query(
            &self.config.retry,
            "mark_processing_batch",
            || async {
                let mut conn = self
                    .acquire_write_conn_metric("mark_processing_batch")
                    .await?;

                let result = sqlx::query(&format!(
                    "WITH selected AS (
                        SELECT id FROM inflight_taskactivations
                        WHERE id = ANY($2) AND status = $3
                        FOR UPDATE SKIP LOCKED
                    )
                    UPDATE inflight_taskactivations SET
                        status = $1,
                        processing_deadline = now() + (processing_deadline_duration * interval '1 second') + (interval '{grace_period} seconds'),
                        heartbeat_deadline = now() + (heartbeat * interval '1 second'),
                        claim_expires_at = NULL
                    FROM selected
                    WHERE inflight_taskactivations.id = selected.id",
                ))
                .bind(ActivationStatus::Processing.to_string())
                .bind(ids)
                .bind(ActivationStatus::Claimed.to_string())
                .execute(&mut *conn)
                .await?;

                Ok(result.rows_affected())
            },
        )
        .await
    }

    /// Get the age of the oldest pending/claimed activation in seconds.
    /// Only activations with status=pending/claimed and processing_attempts=0 are considered
    /// as we are interested in latency to the *first* attempt.
    /// Tasks with delay_until set, will have their age adjusted based on their
    /// delay time. No tasks = 0 lag
    #[framed]
    async fn pending_activation_max_lag(&self, now: &DateTime<Utc>) -> f64 {
        let mut query_builder = QueryBuilder::new(
            "SELECT received_at, delay_until
            FROM inflight_taskactivations
            WHERE status IN (",
        );
        let mut separated = query_builder.separated(", ");
        separated.push_bind(ActivationStatus::Pending.to_string());
        separated.push_bind(ActivationStatus::Claimed.to_string());
        query_builder.push(")");
        query_builder.push(" AND processing_attempts = 0");

        self.add_partition_condition(&mut query_builder, false);

        query_builder.push(" ORDER BY received_at ASC LIMIT 1");

        let result = match query_builder
            .build_query_as::<(DateTime<Utc>, Option<DateTime<Utc>>)>()
            .fetch_optional(&self.read_pool)
            .await
        {
            Ok(row) => row,
            Err(e) => {
                warn!("pending_activation_max_lag query failed: {e}");
                return 0.0;
            }
        };

        if let Some(row) = result {
            let received_at: DateTime<Utc> = row.0;
            let delay_until: Option<DateTime<Utc>> = row.1;
            let millis = now.signed_duration_since(received_at).num_milliseconds()
                - delay_until.map_or(0, |delay_time| {
                    delay_time
                        .signed_duration_since(received_at)
                        .num_milliseconds()
                });
            millis as f64 / 1000.0
        } else {
            // No pending activations means no latency
            0.0
        }
    }

    #[instrument(skip_all)]
    #[framed]
    async fn count_by_status(&self, status: ActivationStatus) -> Result<usize, Error> {
        retry_query(&self.config.retry, "count_by_status", || async {
            let mut query_builder = QueryBuilder::new(
                "SELECT COUNT(*) as count FROM inflight_taskactivations WHERE status = ",
            );
            query_builder.push_bind(status.to_string());
            self.add_partition_condition(&mut query_builder, false);
            let result = query_builder
                .build_query_as::<(i64,)>()
                .fetch_one(&self.read_pool)
                .await?;
            Ok(result.0 as usize)
        })
        .await
    }

    #[framed]
    async fn count(&self) -> Result<usize, Error> {
        retry_query(&self.config.retry, "count", || async {
            let mut query_builder =
                QueryBuilder::new("SELECT COUNT(*) as count FROM inflight_taskactivations");
            self.add_partition_condition(&mut query_builder, true);
            let result = query_builder
                .build_query_as::<(i64,)>()
                .fetch_one(&self.read_pool)
                .await?;
            Ok(result.0 as usize)
        })
        .await
    }

    #[instrument(skip_all)]
    #[framed]
    async fn count_depths(&self, topic: Option<&str>) -> Result<DepthCounts, Error> {
        retry_query(&self.config.retry, "count_depths", || async {
            // Notice that statuses are embedded into the query for simplicity - if the enum is every changed, this must change too!
            let mut query_builder = QueryBuilder::new(
                "SELECT COUNT(*) FILTER (WHERE status = 'Pending'),
                        COUNT(*) FILTER (WHERE status = 'Delay'),
                        COUNT(*) FILTER (WHERE status = 'Claimed'),
                        COUNT(*) FILTER (WHERE status = 'Processing')
                 FROM inflight_taskactivations",
            );

            self.add_partition_condition(&mut query_builder, true);
            if let Some(topic) = topic {
                query_builder.push(" AND topic = ");
                query_builder.push_bind(topic);
            }

            let row: (i64, i64, i64, i64) = query_builder
                .build_query_as()
                .fetch_one(&self.read_pool)
                .await?;

            Ok(DepthCounts {
                pending: row.0 as usize,
                delay: row.1 as usize,
                claimed: row.2 as usize,
                processing: row.3 as usize,
            })
        })
        .await
    }

    #[instrument(skip_all)]
    #[framed]
    async fn count_depths_per_partition(
        &self,
    ) -> Result<HashMap<TopicPartition, DepthCounts>, Error> {
        // Per-owned-(topic, partition) gauge: scoped to owned pairs only (no drain
        // escape) — depths for partitions this broker doesn't own would be
        // meaningless. Grouping by (topic, partition) keeps same-index partitions
        // from different topics distinct.
        let assigned: Vec<TopicPartition> =
            self.partitions.read().unwrap().iter().cloned().collect();
        if assigned.is_empty() {
            return Ok(HashMap::new());
        }

        let mut query_builder = QueryBuilder::new(
            "SELECT topic, partition,
                    COUNT(*) FILTER (WHERE status = 'Pending'),
                    COUNT(*) FILTER (WHERE status = 'Delay'),
                    COUNT(*) FILTER (WHERE status = 'Claimed'),
                    COUNT(*) FILTER (WHERE status = 'Processing')
             FROM inflight_taskactivations WHERE (topic, partition) IN (",
        );
        let mut first = true;
        for tp in &assigned {
            if !first {
                query_builder.push(", ");
            }
            first = false;
            query_builder.push("(");
            query_builder.push_bind(tp.topic.clone());
            query_builder.push(", ");
            query_builder.push_bind(tp.partition);
            query_builder.push(")");
        }
        query_builder.push(") GROUP BY topic, partition");

        let rows: Vec<(String, i32, i64, i64, i64, i64)> = query_builder
            .build_query_as()
            .fetch_all(&self.read_pool)
            .await?;

        let mut counts: HashMap<TopicPartition, DepthCounts> = rows
            .into_iter()
            .map(|(topic, partition, pending, delay, claimed, processing)| {
                (
                    TopicPartition::new(topic, partition),
                    DepthCounts {
                        pending: pending as usize,
                        delay: delay as usize,
                        claimed: claimed as usize,
                        processing: processing as usize,
                    },
                )
            })
            .collect();

        for key in &assigned {
            counts.entry(key.clone()).or_insert(DepthCounts {
                pending: 0,
                delay: 0,
                claimed: 0,
                processing: 0,
            });
        }

        Ok(counts)
    }

    /// Update the status of a specific activation.
    /// If max_attempts is provided (for Retry status), also updates the activation's retry_state.
    #[instrument(skip_all)]
    #[framed]
    async fn set_status(
        &self,
        id: &str,
        status: ActivationStatus,
        max_attempts: Option<u32>,
        delay_on_retry: Option<u64>,
    ) -> Result<Option<Activation>, Error> {
        retry_query(&self.config.retry, "set_status", || async {
            let mut tx = self.begin_write_tx_metric("set_status").await?;

            let sql = format!(
                "UPDATE inflight_taskactivations SET status = $1 WHERE id = $2{RETURNING_COLUMNS}"
            );
            let result: Option<TableRow> = sqlx::query_as(&sql)
                .bind(status.to_string())
                .bind(id)
                .fetch_optional(&mut *tx)
                .await?;

            let Some(mut row) = result else {
                return Ok(None);
            };

            let mut activation = TaskActivation::decode(&row.activation as &[u8])?;
            let mut needs_update = false;
            let task_retry_state = activation.retry_state.get_or_insert_default();

            // Only update the blob if max_attempts actually changed. This should rarely
            // happen after the first retry, since max_attempts comes from the task's
            // retry decorator which stays constant across retries.
            // For raw topics, retry_state starts as None so we create it on first retry.
            if let Some(max_attempts) = max_attempts
                && task_retry_state.max_attempts != max_attempts
            {
                task_retry_state.max_attempts = max_attempts;
                needs_update = true;
            }

            if let Some(delay_on_retry) = delay_on_retry
                && task_retry_state.delay_on_retry != Some(delay_on_retry)
            {
                task_retry_state.delay_on_retry = Some(delay_on_retry);
                needs_update = true;
            }

            if needs_update {
                let updated_activation = activation.encode_to_vec();
                sqlx::query("UPDATE inflight_taskactivations SET activation = $1 WHERE id = $2")
                    .bind(&updated_activation)
                    .bind(id)
                    .execute(&mut *tx)
                    .await?;

                row.activation = Cow::Owned(updated_activation);
            }

            tx.commit().await?;

            Ok(Some(row.into()))
        })
        .await
    }

    /// Return claimed activations to pending and clear their claim leases.
    ///
    /// Each row must still be `Claimed` with the expiry it was claimed under.
    /// That makes this a no-op once the activation was pushed, or once its lease
    /// expired and a later claim took the row, so a late release can never make
    /// a row claimable while another claimant is delivering it.
    #[instrument(skip_all)]
    #[framed]
    async fn release_claims(&self, claims: &[Claim]) -> Result<u64, Error> {
        if claims.is_empty() {
            return Ok(0);
        }

        let (ids, expirations): (Vec<String>, Vec<DateTime<Utc>>) = claims
            .iter()
            .map(|claim| (claim.id.clone(), claim.expires_at))
            .unzip();

        retry_query(&self.config.retry, "release_claims", || async {
            let mut conn = self.acquire_write_conn_metric("release_claims").await?;

            let released = sqlx::query(
                "UPDATE inflight_taskactivations AS t
                 SET claim_expires_at = null,
                     status = $1
                 FROM UNNEST($2::text[], $3::timestamptz[]) AS c(id, claim_expires_at)
                 WHERE t.id = c.id
                     AND t.status = $4
                     AND t.claim_expires_at = c.claim_expires_at",
            )
            .bind(ActivationStatus::Pending.to_string())
            .bind(&ids)
            .bind(&expirations)
            .bind(ActivationStatus::Claimed.to_string())
            .execute(&mut *conn)
            .await?;

            Ok(released.rows_affected())
        })
        .await
    }

    #[instrument(skip_all)]
    #[framed]
    async fn set_status_batch(
        &self,
        ids: &[String],
        status: ActivationStatus,
    ) -> Result<u64, Error> {
        if ids.is_empty() {
            return Ok(0);
        }

        retry_query(&self.config.retry, "set_status_batch", || async {
            let mut conn = self.acquire_write_conn_metric("set_status_batch").await?;

            let result =
                sqlx::query("UPDATE inflight_taskactivations SET status = $1 WHERE id = ANY($2)")
                    .bind(status.to_string())
                    .bind(ids)
                    .execute(&mut *conn)
                    .await?;

            Ok(result.rows_affected())
        })
        .await
    }

    #[instrument(skip_all)]
    #[framed]
    async fn set_processing_deadline(
        &self,
        id: &str,
        deadline: Option<DateTime<Utc>>,
    ) -> Result<(), Error> {
        retry_query(&self.config.retry, "set_processing_deadline", || async {
            let mut conn = self
                .acquire_write_conn_metric("set_processing_deadline")
                .await?;
            sqlx::query(
                "UPDATE inflight_taskactivations SET processing_deadline = $1 WHERE id = $2",
            )
            .bind(deadline.unwrap())
            .bind(id)
            .execute(&mut *conn)
            .await?;
            Ok(())
        })
        .await
    }

    #[instrument(skip_all)]
    #[framed]
    async fn update_heartbeats(&self, ids: &[String]) -> Result<Vec<String>, Error> {
        retry_query(&self.config.retry, "update_heartbeats", || async {
            let mut conn = self.acquire_write_conn_metric("update_heartbeats").await?;
            Ok(sqlx::query_scalar(
                "UPDATE inflight_taskactivations
                SET heartbeat_deadline = now() + (heartbeat * interval '1 second')
                WHERE id = ANY($1) AND status IN ($2, $3) AND heartbeat IS NOT NULL
                RETURNING id",
            )
            .bind(ids)
            .bind(ActivationStatus::Processing.to_string())
            .bind(ActivationStatus::Claimed.to_string())
            .fetch_all(&mut *conn)
            .await?)
        })
        .await
    }

    #[instrument(skip_all)]
    #[framed]
    async fn delete_activation(&self, id: &str) -> Result<(), Error> {
        retry_query(&self.config.retry, "delete_activation", || async {
            let mut conn = self.acquire_write_conn_metric("delete_activation").await?;
            sqlx::query("DELETE FROM inflight_taskactivations WHERE id = $1")
                .bind(id)
                .execute(&mut *conn)
                .await?;
            Ok(())
        })
        .await
    }

    #[instrument(skip_all)]
    #[framed]
    async fn delete_activation_batch(&self, ids: &[String]) -> Result<u64, Error> {
        retry_query(&self.config.retry, "delete_activation_batch", || async {
            let mut conn = self
                .acquire_write_conn_metric("delete_activation_batch")
                .await?;
            let result = sqlx::query("DELETE FROM inflight_taskactivations WHERE id = ANY($1)")
                .bind(ids)
                .execute(&mut *conn)
                .await?;
            Ok(result.rows_affected())
        })
        .await
    }

    #[instrument(skip_all)]
    #[framed]
    async fn get_retry_activations(&self) -> Result<Vec<Activation>, Error> {
        retry_query(&self.config.retry, "get_retry_activations", || async {
            let mut query_builder = QueryBuilder::new(
                "SELECT id,
                        activation,
                        topic,
                        partition,
                        kafka_offset AS offset,
                        added_at,
                        received_at,
                        processing_attempts,
                        expires_at,
                        delay_until,
                        processing_deadline_duration,
                        processing_deadline,
                        claim_expires_at,
                        heartbeat,
                        heartbeat_deadline,
                        status,
                        at_most_once,
                        application,
                        namespace,
                        taskname,
                        on_attempts_exceeded,
                        bucket
                    FROM inflight_taskactivations
                    WHERE status = ",
            );
            query_builder.push_bind(ActivationStatus::Retry.to_string());
            self.add_partition_condition(&mut query_builder, false);

            Ok(query_builder
                .build_query_as::<TableRow>()
                .fetch_all(&self.read_pool)
                .await?
                .into_iter()
                .map(|row: TableRow| row.into())
                .collect())
        })
        .await
    }

    // Used in tests
    #[framed]
    async fn clear(&self) -> Result<(), Error> {
        let mut conn = self.acquire_write_conn_metric("clear").await?;
        sqlx::query("TRUNCATE TABLE inflight_taskactivations")
            .execute(&mut *conn)
            .await?;
        Ok(())
    }

    /// Revert expired push claims back to pending status.
    #[instrument(skip_all)]
    #[framed]
    async fn handle_claim_expiration(&self) -> Result<u64, Error> {
        let now = Utc::now();
        let mut conn = self
            .acquire_write_conn_metric("handle_claim_expiration")
            .await?;

        let mut query_builder = QueryBuilder::new(
            "UPDATE inflight_taskactivations
             SET claim_expires_at = null,
                 status = ",
        );
        query_builder.push_bind(ActivationStatus::Pending.to_string());
        query_builder.push(
            " WHERE claim_expires_at IS NOT NULL
                 AND claim_expires_at < ",
        );
        query_builder.push_bind(now);
        query_builder.push(" AND status = ");
        query_builder.push_bind(ActivationStatus::Claimed.to_string());
        self.add_partition_condition(&mut query_builder, false);

        let released = query_builder.build().execute(&mut *conn).await?;

        Ok(released.rows_affected())
    }

    /// Update tasks that are in processing and have exceeded their processing deadline
    /// Exceeding a processing deadline does not consume a retry as we don't know
    /// if a worker took the task and was killed, or failed.
    #[instrument(skip_all)]
    #[framed]
    async fn handle_processing_deadline(&self) -> Result<u64, Error> {
        let now = Utc::now();
        let mut atomic = self.write_pool.begin().await?;
        let mut modified_rows = 0;

        for (deadline, filter, reason) in [
            ("processing_deadline", "", "processing_deadline"),
            (
                "heartbeat_deadline",
                " AND heartbeat IS NOT NULL",
                "heartbeat",
            ),
        ] {
            // At-most-once tasks that fail their deadlines go directly to failure
            // there are no retries, as the worker will reject the task due to at_most_once keys.
            let mut query_builder = QueryBuilder::new(
                "UPDATE inflight_taskactivations
                SET processing_deadline = null, heartbeat_deadline = null, status = ",
            );
            query_builder.push_bind(ActivationStatus::Failure.to_string());
            query_builder.push(format!(" WHERE {deadline} < "));
            query_builder.push_bind(now);
            query_builder.push(filter);
            query_builder.push(" AND at_most_once = TRUE AND status = ");
            query_builder.push_bind(ActivationStatus::Processing.to_string());

            self.add_partition_condition(&mut query_builder, false);

            let mut reset = 0;
            if let Ok(query_res) = query_builder.build().execute(&mut *atomic).await {
                reset = query_res.rows_affected();
            }

            // Update regular tasks.
            // Increment processing_attempts by 1 and reset deadlines to null.
            let mut query_builder = QueryBuilder::new(
                "UPDATE inflight_taskactivations
                SET processing_deadline = null, heartbeat_deadline = null, status = ",
            );
            query_builder.push_bind(ActivationStatus::Pending.to_string());
            query_builder.push(", processing_attempts = processing_attempts + 1");
            query_builder.push(format!(" WHERE {deadline} < "));
            query_builder.push_bind(now);
            query_builder.push(filter);
            query_builder.push(" AND status = ");
            query_builder.push_bind(ActivationStatus::Processing.to_string());
            self.add_partition_condition(&mut query_builder, false);

            let Ok(query_res) = query_builder.build().execute(&mut *atomic).await else {
                return Err(anyhow!("Could not update tasks past {deadline}"));
            };
            reset += query_res.rows_affected();

            metrics::counter!("upkeep.handle_processing_deadline.reset", "reason" => reason)
                .increment(reset);
            modified_rows += reset;
        }

        atomic.commit().await?;

        Ok(modified_rows)
    }

    /// Update tasks that have exceeded their max processing attempts.
    /// These tasks are set to status=failure and will be handled by handle_failed_tasks accordingly.
    #[instrument(skip_all)]
    #[framed]
    async fn handle_processing_attempts(&self) -> Result<u64, Error> {
        let mut conn = self
            .acquire_write_conn_metric("handle_processing_attempts")
            .await?;
        let mut query_builder = QueryBuilder::new(
            "UPDATE inflight_taskactivations
            SET status = ",
        );
        query_builder.push_bind(ActivationStatus::Failure.to_string());
        query_builder.push(" WHERE processing_attempts >= ");
        query_builder.push_bind(self.config.max_processing_attempts as i32);
        query_builder.push(" AND status = ");
        query_builder.push_bind(ActivationStatus::Pending.to_string());
        self.add_partition_condition(&mut query_builder, false);
        let processing_attempts_result = query_builder.build().execute(&mut *conn).await;

        if let Ok(query_res) = processing_attempts_result {
            return Ok(query_res.rows_affected());
        }

        Err(anyhow!("Could not update tasks past processing_deadline"))
    }

    /// Perform upkeep work for tasks that are past expires_at deadlines
    ///
    /// Tasks that are pending and past their expires_at deadline are updated
    /// to have status=failure so that they can be discarded/deadlettered by handle_failed_tasks
    ///
    /// The number of impacted records is returned in a Result.
    #[instrument(skip_all)]
    #[framed]
    async fn handle_expires_at(&self) -> Result<u64, Error> {
        let now = Utc::now();
        let mut conn = self.acquire_write_conn_metric("handle_expires_at").await?;
        let mut query_builder =
            QueryBuilder::new("DELETE FROM inflight_taskactivations WHERE status = ");
        query_builder.push_bind(ActivationStatus::Pending.to_string());
        query_builder.push(" AND expires_at IS NOT NULL AND expires_at < ");
        query_builder.push_bind(now);
        self.add_partition_condition(&mut query_builder, false);
        let result = query_builder.build().execute(&mut *conn).await?;

        Ok(result.rows_affected())
    }

    /// Perform upkeep work for tasks that are past delay_until deadlines
    ///
    /// Tasks that are delayed and past their delay_until deadline are updated
    /// to have status=pending so that they can be executed by workers
    ///
    /// The number of impacted records is returned in a Result.
    #[instrument(skip_all)]
    #[framed]
    async fn handle_delay_until(&self) -> Result<u64, Error> {
        let now = Utc::now();
        let mut conn = self.acquire_write_conn_metric("handle_delay_until").await?;

        let mut query_builder = QueryBuilder::new(
            "UPDATE inflight_taskactivations
                SET status = ",
        );
        query_builder.push_bind(ActivationStatus::Pending.to_string());
        query_builder.push(" WHERE delay_until IS NOT NULL AND delay_until < ");
        query_builder.push_bind(now);
        query_builder.push(" AND status = ");
        query_builder.push_bind(ActivationStatus::Delay.to_string());
        self.add_partition_condition(&mut query_builder, false);
        let update_result = query_builder.build().execute(&mut *conn).await?;

        Ok(update_result.rows_affected())
    }

    /// Perform upkeep work related to status=failure
    ///
    /// Activations that are status=failure need to either be discarded by setting status=complete
    /// or need to be moved to deadletter and are returned in the Result.
    /// Once dead-lettered tasks have been added to Kafka those tasks can have their status set to
    /// complete.
    #[instrument(skip_all)]
    #[framed]
    async fn handle_failed_tasks(&self) -> Result<FailedTasksForwarder, Error> {
        let mut atomic = self.write_pool.begin().await?;

        let mut query_builder = QueryBuilder::new(
            "SELECT id, activation, on_attempts_exceeded FROM inflight_taskactivations WHERE status = ",
        );
        query_builder.push_bind(ActivationStatus::Failure.to_string());
        self.add_partition_condition(&mut query_builder, false);
        let failed_tasks = query_builder
            .build_query_as::<(String, Vec<u8>, i32)>()
            .fetch_all(&mut *atomic)
            .await?;

        let mut forwarder = FailedTasksForwarder {
            to_discard: vec![],
            to_deadletter: vec![],
        };

        for record in failed_tasks.iter() {
            let activation_data: &[u8] = record.1.as_slice();
            let id: String = record.0.clone();
            // We could be deadlettering because of activation.expires
            // when a task expires we still deadletter if configured.
            let on_attempts_exceeded: OnAttemptsExceeded = record.2.try_into().unwrap();
            if on_attempts_exceeded == OnAttemptsExceeded::Discard
                || on_attempts_exceeded == OnAttemptsExceeded::Unspecified
            {
                forwarder.to_discard.push((id, activation_data.to_vec()))
            } else if on_attempts_exceeded == OnAttemptsExceeded::Deadletter {
                forwarder.to_deadletter.push((id, activation_data.to_vec()))
            }
        }

        if !forwarder.to_discard.is_empty() {
            let mut query_builder = QueryBuilder::new("UPDATE inflight_taskactivations ");
            query_builder
                .push("SET status = ")
                .push_bind(ActivationStatus::Complete.to_string())
                .push(" WHERE id IN (");

            let mut separated = query_builder.separated(", ");
            for (id, _body) in forwarder.to_discard.iter() {
                separated.push_bind(id);
            }
            separated.push_unseparated(")");

            query_builder.build().execute(&mut *atomic).await?;
        }

        atomic.commit().await?;

        Ok(forwarder)
    }

    /// Mark a collection of tasks as complete by id
    #[instrument(skip_all)]
    #[framed]
    async fn mark_completed(&self, ids: Vec<String>) -> Result<u64, Error> {
        if ids.is_empty() {
            return Ok(0);
        }
        retry_query(&self.config.retry, "mark_completed", || async {
            let mut query_builder = QueryBuilder::new("UPDATE inflight_taskactivations ");
            query_builder
                .push("SET status = ")
                .push_bind(ActivationStatus::Complete.to_string())
                .push(" WHERE id IN (");

            let mut separated = query_builder.separated(", ");
            for id in ids.iter() {
                separated.push_bind(id);
            }
            separated.push_unseparated(")");
            let mut conn = self.acquire_write_conn_metric("mark_completed").await?;
            let result = query_builder.build().execute(&mut *conn).await?;

            Ok(result.rows_affected())
        })
        .await
    }

    /// Remove completed tasks.
    /// This method is a garbage collector for the activation store.
    #[instrument(skip_all)]
    #[framed]
    async fn remove_completed(&self) -> Result<u64, Error> {
        let mut conn = self.acquire_write_conn_metric("remove_completed").await?;
        let mut query_builder =
            QueryBuilder::new("DELETE FROM inflight_taskactivations WHERE status = ");
        query_builder.push_bind(ActivationStatus::Complete.to_string());
        self.add_partition_condition(&mut query_builder, false);
        let result = query_builder.build().execute(&mut *conn).await?;

        Ok(result.rows_affected())
    }

    /// Remove killswitched tasks.
    #[instrument(skip_all)]
    #[framed]
    async fn remove_killswitched(&self, killswitched_tasks: Vec<String>) -> Result<u64, Error> {
        let mut query_builder =
            QueryBuilder::new("DELETE FROM inflight_taskactivations WHERE taskname IN (");
        let mut separated = query_builder.separated(", ");
        for taskname in killswitched_tasks.iter() {
            separated.push_bind(taskname);
        }
        separated.push_unseparated(")");
        self.add_partition_condition(&mut query_builder, false);
        let mut conn = self
            .acquire_write_conn_metric("remove_killswitched")
            .await?;
        let query = query_builder.build().execute(&mut *conn).await?;

        Ok(query.rows_affected())
    }

    /// Remove tasks matching argument-based killswitch selectors. Scans the rows for each
    /// selector's taskname, decodes the activation, and deletes the ids that match. Decode
    /// failures fail open (the task is kept).
    #[instrument(skip_all)]
    #[framed]
    async fn remove_killswitched_selectors(
        &self,
        selectors: Vec<KillswitchSelector>,
    ) -> Result<u64, Error> {
        let mut conn = self
            .acquire_write_conn_metric("remove_killswitched_selectors")
            .await?;

        let mut matched_ids: Vec<String> = Vec::new();
        for selector in selectors.iter() {
            let mut select_builder = QueryBuilder::new(
                "SELECT id, activation FROM inflight_taskactivations WHERE taskname = ",
            );
            select_builder.push_bind(&selector.name);
            self.add_partition_condition(&mut select_builder, false);
            let rows: Vec<PgRow> = select_builder.build().fetch_all(&mut *conn).await?;
            for row in rows.iter() {
                let activation_data: &[u8] = row.get("activation");
                let Ok(activation) = TaskActivation::decode(activation_data) else {
                    continue; // fail open
                };
                if crate::killswitch::selector_matches(selector, &activation) {
                    matched_ids.push(row.get("id"));
                }
            }
        }

        if matched_ids.is_empty() {
            return Ok(0);
        }

        let mut query_builder =
            QueryBuilder::new("DELETE FROM inflight_taskactivations WHERE id IN (");
        let mut separated = query_builder.separated(", ");
        for id in matched_ids.iter() {
            separated.push_bind(id);
        }
        separated.push_unseparated(")");
        self.add_partition_condition(&mut query_builder, false);
        let query = query_builder.build().execute(&mut *conn).await?;

        Ok(query.rows_affected())
    }

    // Used in tests
    #[framed]
    async fn remove_db(&self) -> Result<(), Error> {
        self.read_pool.close().await;
        self.write_pool.close().await;
        let default_pool =
            create_default_postgres_pool(&self.connection, &self.config.pg.default_database_name)
                .await?;
        let _ = sqlx::query(format!("DROP DATABASE {}", self.config.pg.database_name).as_str())
            .bind(&self.config.pg.database_name)
            .execute(&default_pool)
            .await;
        let _ = default_pool.close().await;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::config::DEFAULT_TOPIC;
    use crate::store::activation::ActivationStatus;
    use crate::store::traits::ActivationStore;
    use crate::store::types::TopicPartition;
    use crate::test_utils::{create_integration_config, make_activations};

    use super::{PostgresStore, migrate};

    /// A claim that commits but whose response is lost leaves its rows claimed under the
    /// claim's token. Releasing that token returns exactly those rows to pending, without
    /// touching rows claimed by another call, even one with the same lease.
    #[tokio::test]
    async fn test_release_claim_token_postgres() {
        let config = create_integration_config();
        migrate(&config.store).await.unwrap();
        let store = PostgresStore::new(&config).await.unwrap();
        store.assign_partitions(&mut std::iter::once(TopicPartition::new(DEFAULT_TOPIC, 0)));

        let batch = make_activations(4);
        assert!(store.store(&batch).await.is_ok());

        let lost = store
            .claim_activations_for_push(Some(2), None)
            .await
            .unwrap();
        let kept = store
            .claim_activations_for_push(Some(2), None)
            .await
            .unwrap();
        assert_eq!(lost.len(), 2);
        assert_eq!(kept.len(), 2);

        let token: Option<String> =
            sqlx::query_scalar("SELECT claim_token FROM inflight_taskactivations WHERE id = $1")
                .bind(&lost[0].id)
                .fetch_one(&store.write_pool)
                .await
                .unwrap();
        let token = token.unwrap();

        // Give both batches the same lease, as two concurrent fetchers can
        let same_lease = sqlx::query(
            "UPDATE inflight_taskactivations SET claim_expires_at = now() + interval '1 minute'
             WHERE status = $1 AND namespace = $2",
        )
        .bind(ActivationStatus::Claimed.to_string())
        .bind(&batch[0].namespace)
        .execute(&store.write_pool)
        .await
        .unwrap();
        assert_eq!(same_lease.rows_affected(), 4);

        assert_eq!(store.release_claim_token(&token).await.unwrap(), 2);

        for activation in &lost {
            let row = store.get_by_id(&activation.id).await.unwrap().unwrap();
            assert_eq!(row.status, ActivationStatus::Pending);
            assert_eq!(row.claim_expires_at, None);
        }
        for activation in &kept {
            let row = store.get_by_id(&activation.id).await.unwrap().unwrap();
            assert_eq!(row.status, ActivationStatus::Claimed);
        }

        store.remove_db().await.unwrap();
    }
}
