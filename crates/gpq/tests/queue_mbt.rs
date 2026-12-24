//! Model-based test of the Remote queue: replays traces of `spec/queue.qnt` against the real
//! `gpq_remote::db` functions and a migrated `PostgreSQL`.
//!
//! Every step of a trace runs the transaction that `scheduler.rs`, `session.rs`, `expiry.rs` or
//! `native/generation.rs` runs for that event. Its answer and the resulting `generations`,
//! `attempts` and `device_pools` rows are then compared with the specification. Run with
//! `npm --prefix crates/gpq/spec run mbt`, which puts the pinned Quint on `PATH`.

#[expect(
    dead_code,
    reason = "the scaffolding is shared with the `postgres` suite, which uses all of it"
)]
mod support;

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, bail, ensure};
use chrono::{DateTime, Utc};
use gpq_domain::{
    AttemptId, ContentHash, DevicePoolId, FailureKind, GenerationId, GenerationParameters,
    ImageParameters, ModelAssetRole, ModelFamily, ModelManifest, RetryDecision, ShapeLimits,
    TenantId, WorkerId, lease_expiry_from,
};
use gpq_remote::db::{attempts, catalog, generations, native_exclusions, workers};
use quint_connect::{Driver, Result, State, Step, quint_run, switch};
use serde::Deserialize;
use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use support::{
    GenerationSpec, Harness, hmac_digest, insert_generation, insert_tenant, insert_worker,
    tenant_tx,
};
use tokio::runtime::Runtime;
use uuid::Uuid;

const GENERATIONS: [&str; 4] = ["g1", "g2", "g3", "g4"];
const POOLS: [&str; 2] = ["p1", "p2"];
const SWEEP_LIMIT: i64 = 200;

#[derive(Debug, Deserialize, PartialEq)]
struct SpecState {
    world: World,
    outcome: String,
}

#[derive(Debug, Deserialize, PartialEq)]
struct World {
    gens: BTreeMap<String, Generation>,
    attempts: BTreeMap<i64, Attempt>,
    pools: BTreeMap<String, Pool>,
}

#[derive(Debug, Deserialize, PartialEq)]
struct Generation {
    phase: String,
    count: i32,
    /// Number of the accepted Attempt, 0 for none.
    accepted: i64,
    rejected: BTreeSet<String>,
    failure: String,
}

#[derive(Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Attempt {
    // `gen` is a keyword.
    #[serde(rename = "gen")]
    generation: String,
    pool: String,
    phase: String,
    lapsed: bool,
    overdue: bool,
    cancel_requested: bool,
    failure: String,
}

#[derive(Debug, Default, Deserialize, PartialEq)]
struct Pool {
    known: bool,
    ready: bool,
    total: i32,
    claimed: i32,
}

/// The rows of one trace, which owns a fresh Tenant.
struct Fixture {
    tenant: TenantId,
    generations: BTreeMap<String, GenerationId>,
    /// One Worker per Pool, both named after the Pool.
    workers: BTreeMap<String, WorkerId>,
    /// The latest row of each Pool.
    pools: BTreeMap<String, DevicePoolId>,
    /// Attempts in creation order with their Generation and Pool.
    attempts: Vec<(AttemptId, String, String)>,
}

/// The database shared by all traces.
struct Database {
    runtime: Runtime,
    harness: Harness,
}

struct QueueDriver {
    database: Option<Database>,
    fixture: Option<Fixture>,
    outcome: String,
}

fn model_manifest() -> ModelManifest {
    let asset = ContentHash::digest(b"model asset");
    ModelManifest {
        family: ModelFamily::QwenImage21,
        assets: BTreeMap::from([
            (ModelAssetRole::Diffusion, asset),
            (ModelAssetRole::TextEncoder, asset),
            (ModelAssetRole::VisionEncoder, asset),
            (ModelAssetRole::Vae, asset),
        ]),
        default_loras: Vec::new(),
        sampling: ModelFamily::QwenImage21.default_sampling_preset(),
    }
}

fn parameters() -> GenerationParameters {
    GenerationParameters::Image(ImageParameters {
        prompt: "a mountain".to_owned(),
        negative_prompt: String::new(),
        width: 512,
        height: 512,
        steps: None,
        cfg_scale: None,
        references: Vec::new(),
        loras: Vec::new(),
        sigmas: None,
    })
}

/// What `session::pool_upsert_from_proto` makes of an advertisement. A native Pool has one Slot
/// while it is ready and none otherwise (`gpq-worker`'s `pool.rs`).
fn advertisement(pool: &str, ready: bool) -> anyhow::Result<workers::PoolUpsert> {
    let capacity = 1 << 40;
    Ok(workers::PoolUpsert {
        pool_key: pool.to_owned(),
        accelerator: "metal".to_owned(),
        accelerator_version: String::new(),
        ready,
        unready_reason: String::new(),
        total_slots: u32::from(ready),
        resident_model_sha256: None,
        accelerator_memory_bytes: None,
        probes: BTreeMap::new(),
        model_hashes: vec![model_manifest().canonical_hash()?],
        image_loras: Vec::new(),
        shape_limits: ShapeLimits {
            max_image_pixels: Some(capacity),
            max_video_pixels: Some(capacity),
            max_video_frames: Some(1000),
            max_steps: Some(1000),
        },
    })
}

async fn clock(tx: &mut Transaction<'static, Postgres>) -> sqlx::Result<DateTime<Utc>> {
    sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&mut **tx)
        .await
}

fn answer(accepted: bool, yes: &str) -> String {
    if accepted { yes } else { "refused" }.to_owned()
}

impl Fixture {
    async fn new(db: &PgPool) -> anyhow::Result<Self> {
        let tenant = Uuid::now_v7();
        insert_tenant(db, tenant, &tenant.to_string()).await?;
        let manifest = model_manifest();
        let version = manifest.canonical_hash()?;
        let mut tx = tenant_tx(db, tenant).await?;
        catalog::register_model_versions(
            &mut tx,
            TenantId::from_uuid(tenant),
            &[(version, manifest)],
        )
        .await?;
        tx.commit().await?;

        let mut fixture = Self {
            tenant: TenantId::from_uuid(tenant),
            generations: BTreeMap::new(),
            workers: BTreeMap::new(),
            pools: BTreeMap::new(),
            attempts: Vec::new(),
        };
        for name in GENERATIONS {
            let id = insert_generation(db, &GenerationSpec::new(tenant, version.to_hex())).await?;
            sqlx::query("UPDATE generations SET parameters = $2 WHERE id = $1")
                .bind(id)
                .bind(serde_json::to_value(parameters())?)
                .execute(db)
                .await?;
            fixture
                .generations
                .insert(name.to_owned(), GenerationId::from_uuid(id));
        }
        for name in POOLS {
            let id = Uuid::now_v7();
            let credential = hmac_digest(&[1; 32], &id.to_string());
            insert_worker(db, tenant, id, name, &credential, None).await?;
            fixture
                .workers
                .insert(name.to_owned(), WorkerId::from_uuid(id));
            fixture.report(db, name, Some(true)).await?;
        }
        Ok(fixture)
    }

    async fn begin(&self, db: &PgPool) -> anyhow::Result<Transaction<'static, Postgres>> {
        Ok(tenant_tx(db, self.tenant.as_uuid()).await?)
    }

    fn generation(&self, name: &str) -> anyhow::Result<GenerationId> {
        self.generations
            .get(name)
            .copied()
            .with_context(|| format!("unknown generation {name}"))
    }

    fn worker(&self, pool: &str) -> anyhow::Result<WorkerId> {
        self.workers
            .get(pool)
            .copied()
            .with_context(|| format!("unknown pool {pool}"))
    }

    /// The Attempt with this number and the Worker that leased it.
    fn attempt(&self, number: i64) -> anyhow::Result<(AttemptId, WorkerId)> {
        let index = usize::try_from(number - 1)?;
        let (id, _, pool) = self
            .attempts
            .get(index)
            .with_context(|| format!("unknown attempt {number}"))?;
        Ok((*id, self.worker(pool)?))
    }

    /// `scheduler::try_assign`.
    async fn lease(
        &mut self,
        db: &PgPool,
        generation: &str,
        pool: &str,
    ) -> anyhow::Result<&'static str> {
        let (id, worker) = (self.generation(generation)?, self.worker(pool)?);
        let pool_id = *self.pools.get(pool).context("the pool was never known")?;
        let mut tx = self.begin(db).await?;
        let now = clock(&mut tx).await?;
        if native_exclusions::excluded_pools(&mut tx, self.tenant, id)
            .await?
            .contains(&pool_id)
        {
            return Ok("excluded");
        }
        if !workers::claim_slot(&mut tx, self.tenant, pool_id).await? {
            return Ok("no_slot");
        }
        let expiry = lease_expiry_from(now);
        let attempt =
            match attempts::create(&mut tx, self.tenant, id, worker, pool_id, "slot-0", expiry)
                .await
            {
                Ok(attempt) => attempt,
                Err(attempts::CreateAttemptError::NotQueued) => return Ok("not_queued"),
                Err(error) => return Err(error.into()),
            };
        generations::mark_running(&mut tx, self.tenant, id, now).await?;
        tx.commit().await?;
        self.attempts
            .push((attempt.attempt_id(), generation.to_owned(), pool.to_owned()));
        Ok("leased")
    }

    /// `session::try_handle_attempt_running`.
    async fn confirm_running(&self, db: &PgPool, number: i64) -> anyhow::Result<String> {
        let (id, worker) = self.attempt(number)?;
        let mut tx = self.begin(db).await?;
        let now = clock(&mut tx).await?;
        let confirmed = attempts::mark_running(&mut tx, self.tenant, id, worker, now).await?;
        if confirmed {
            let generation =
                attempts::generation_id_of(&mut tx, self.tenant, id, worker, now).await?;
            let generation = generation.context("a confirmed attempt has no generation")?;
            generations::mark_running(&mut tx, self.tenant, generation, now).await?;
        }
        tx.commit().await?;
        Ok(answer(confirmed, "confirmed"))
    }

    async fn heartbeat(&self, db: &PgPool, number: i64) -> anyhow::Result<String> {
        let (id, worker) = self.attempt(number)?;
        let mut tx = self.begin(db).await?;
        let now = clock(&mut tx).await?;
        let lost = attempts::heartbeat(&mut tx, self.tenant, worker, &[id], now).await?;
        tx.commit().await?;
        Ok(answer(lost.is_empty(), "renewed"))
    }

    /// Moves a deadline of an Attempt into the past instead of waiting for it.
    async fn pass(&self, db: &PgPool, number: i64, statement: &'static str) -> anyhow::Result<()> {
        let (id, _) = self.attempt(number)?;
        let result = sqlx::query(statement)
            .bind(id.as_uuid())
            .execute(db)
            .await?;
        ensure!(result.rows_affected() == 1, "attempt {number} has no row");
        Ok(())
    }

    /// `expiry::expire_leases`.
    async fn sweep_leases(&self, db: &PgPool) -> anyhow::Result<()> {
        let mut tx = self.begin(db).await?;
        let now = clock(&mut tx).await?;
        for attempt in attempts::expired_leases(&mut tx, self.tenant, now, SWEEP_LIMIT).await? {
            let id = attempt.attempt_id();
            attempts::request_cancel(&mut tx, self.tenant, id, now).await?;
            let settled = attempts::record_lease_expiry(&mut tx, self.tenant, id, now).await?;
            ensure!(settled.is_some(), "an expired lease was not settled");
        }
        Ok(tx.commit().await?)
    }

    /// `expiry::enforce_execution_deadlines`.
    async fn sweep_deadlines(&self, db: &PgPool) -> anyhow::Result<()> {
        let mut tx = self.begin(db).await?;
        let now = clock(&mut tx).await?;
        for attempt in attempts::overdue_executions(&mut tx, self.tenant, now, SWEEP_LIMIT).await? {
            let failure = attempts::FailureDetails {
                kind: FailureKind::ExecutionTimedOut,
                message: "execution exceeded its resolved timeout",
                worker_retry_hint: false,
            };
            let id = attempt.attempt_id();
            let settled = attempts::record_failure(&mut tx, self.tenant, id, failure, now).await?;
            ensure!(settled.is_some(), "an overdue attempt was not settled");
        }
        Ok(tx.commit().await?)
    }

    /// `expiry::propagate_cancellations`.
    async fn sweep_cancellations(&self, db: &PgPool) -> anyhow::Result<()> {
        let mut tx = self.begin(db).await?;
        let now = clock(&mut tx).await?;
        let waiting =
            attempts::live_for_cancelling_generations(&mut tx, self.tenant, SWEEP_LIMIT).await?;
        for attempt in waiting {
            attempts::request_cancel(&mut tx, self.tenant, attempt.attempt_id(), now).await?;
        }
        Ok(tx.commit().await?)
    }

    async fn result(&self, db: &PgPool, number: i64) -> anyhow::Result<&'static str> {
        let (id, worker) = self.attempt(number)?;
        let mut tx = self.begin(db).await?;
        let now = clock(&mut tx).await?;
        let outcome = generations::accept_result(&mut tx, self.tenant, id, worker, now).await?;
        tx.commit().await?;
        Ok(match outcome {
            generations::AcceptOutcome::Accepted(_) => "accepted",
            generations::AcceptOutcome::AcceptedReplay => "replay",
            generations::AcceptOutcome::StaleLease => "stale",
            generations::AcceptOutcome::AlreadyAccepted => "already_accepted",
            generations::AcceptOutcome::Terminal => "terminal",
        })
    }

    async fn report_failure(
        &self,
        db: &PgPool,
        number: i64,
        kind: &str,
    ) -> anyhow::Result<&'static str> {
        let (id, worker) = self.attempt(number)?;
        let kind = match kind {
            "backend_crashed" => FailureKind::BackendCrashed,
            "transfer_failed" => FailureKind::TransferFailed,
            "invalid_input" => FailureKind::InvalidInput,
            "out_of_memory" => FailureKind::OutOfMemory,
            _ => bail!("unknown failure kind {kind}"),
        };
        let failure = attempts::FailureDetails {
            kind,
            message: "reported by the worker",
            worker_retry_hint: true,
        };
        let mut tx = self.begin(db).await?;
        let now = clock(&mut tx).await?;
        let settled =
            attempts::record_failure_for_worker(&mut tx, self.tenant, id, worker, failure, now)
                .await?;
        tx.commit().await?;
        Ok(match settled {
            None => "refused",
            Some((_, RetryDecision::Requeue)) => "requeue",
            Some((_, RetryDecision::Fail)) => "fail",
        })
    }

    async fn reject_lease(&self, db: &PgPool, number: i64) -> anyhow::Result<String> {
        let (id, worker) = self.attempt(number)?;
        let kind = FailureKind::UnsupportedCapability;
        let mut tx = self.begin(db).await?;
        let now = clock(&mut tx).await?;
        let rejected =
            attempts::reject_lease(&mut tx, self.tenant, id, worker, kind, "", now).await?;
        tx.commit().await?;
        Ok(answer(rejected.is_some(), "rejected"))
    }

    /// `native::generation::cancel_generation`.
    async fn cancel(&self, db: &PgPool, generation: &str) -> anyhow::Result<&'static str> {
        let id = self.generation(generation)?;
        let mut tx = self.begin(db).await?;
        let now = clock(&mut tx).await?;
        let outcome = generations::cancel(&mut tx, self.tenant, id, now).await?;
        tx.commit().await?;
        Ok(match outcome {
            generations::CancelOutcome::Cancelled => "cancelled",
            generations::CancelOutcome::Cancelling => "cancelling",
            generations::CancelOutcome::Unchanged => "unchanged",
        })
    }

    async fn acknowledge_cancel(&self, db: &PgPool, number: i64) -> anyhow::Result<String> {
        let (id, worker) = self.attempt(number)?;
        let mut tx = self.begin(db).await?;
        let now = clock(&mut tx).await?;
        let settled = attempts::acknowledge_cancel(&mut tx, self.tenant, id, worker, now).await?;
        tx.commit().await?;
        Ok(answer(settled.is_some(), "cancelled"))
    }

    async fn expire(&self, db: &PgPool, generation: &str) -> anyhow::Result<String> {
        let id = self.generation(generation)?;
        let mut tx = self.begin(db).await?;
        let now = clock(&mut tx).await?;
        let expired = generations::expire(&mut tx, self.tenant, id, now).await?;
        tx.commit().await?;
        Ok(answer(expired, "expired"))
    }

    /// `session::try_handle_capability_report`; `None` leaves the Pool out of the report.
    async fn report(&mut self, db: &PgPool, pool: &str, ready: Option<bool>) -> anyhow::Result<()> {
        let worker = self.worker(pool)?;
        let advertised = ready.map(|ready| advertisement(pool, ready)).transpose()?;
        let advertised: Vec<_> = advertised.into_iter().collect();
        let mut tx = self.begin(db).await?;
        workers::upsert_pools(&mut tx, self.tenant, worker, &advertised).await?;
        let id: Option<Uuid> = sqlx::query_scalar(
            "SELECT id FROM device_pools WHERE tenant_id = $1 AND worker_id = $2",
        )
        .bind(self.tenant.as_uuid())
        .bind(worker.as_uuid())
        .fetch_optional(&mut *tx)
        .await?;
        tx.commit().await?;
        if let Some(id) = id {
            self.pools
                .insert(pool.to_owned(), DevicePoolId::from_uuid(id));
        }
        Ok(())
    }

    fn pool_name(&self, id: Uuid) -> anyhow::Result<String> {
        self.pools
            .iter()
            .find(|(_, pool)| pool.as_uuid() == id)
            .map(|(name, _)| name.clone())
            .context("a row names an unknown pool")
    }

    fn attempt_number(&self, id: Uuid) -> anyhow::Result<i64> {
        self.attempts
            .iter()
            .zip(1..)
            .find(|((attempt, ..), _)| attempt.as_uuid() == id)
            .map(|(_, number)| number)
            .context("a row names an unknown attempt")
    }

    async fn world(&self, db: &PgPool) -> anyhow::Result<World> {
        let mut tx = self.begin(db).await?;
        let world = World {
            gens: self.generation_rows(&mut tx).await?,
            attempts: self.attempt_rows(&mut tx).await?,
            pools: self.pool_rows(&mut tx).await?,
        };
        let queued = generations::queued_candidates(&mut tx, self.tenant, SWEEP_LIMIT).await?;
        let queued: BTreeSet<_> = queued.iter().map(|row| row.generation_id).collect();
        for (name, id) in &self.generations {
            ensure!(
                queued.contains(id) == (world.gens[name].phase == "queued"),
                "the scheduler disagrees about whether {name} is queued"
            );
        }
        Ok(world)
    }

    async fn generation_rows(
        &self,
        conn: &mut PgConnection,
    ) -> anyhow::Result<BTreeMap<String, Generation>> {
        #[derive(sqlx::FromRow)]
        struct Row {
            id: Uuid,
            state: String,
            attempt_count: i32,
            accepted_attempt_id: Option<Uuid>,
            failure_kind: Option<String>,
            rejected: Vec<Uuid>,
        }
        let rows: Vec<Row> = sqlx::query_as(
            "SELECT id, state, attempt_count, accepted_attempt_id, failure_kind, \
                ARRAY(SELECT pool_id FROM generation_pool_rejections r \
                    WHERE r.generation_id = g.id) AS rejected \
             FROM generations g",
        )
        .fetch_all(conn)
        .await?;
        rows.into_iter()
            .map(|row| {
                let (name, _) = self
                    .generations
                    .iter()
                    .find(|(_, id)| id.as_uuid() == row.id)
                    .context("unknown generation row")?;
                let accepted = row.accepted_attempt_id.map(|id| self.attempt_number(id));
                let rejected = row.rejected.into_iter().map(|pool| self.pool_name(pool));
                let generation = Generation {
                    phase: row.state,
                    count: row.attempt_count,
                    accepted: accepted.transpose()?.unwrap_or(0),
                    rejected: rejected.collect::<anyhow::Result<_>>()?,
                    failure: row.failure_kind.unwrap_or_default(),
                };
                Ok((name.clone(), generation))
            })
            .collect()
    }

    async fn attempt_rows(
        &self,
        conn: &mut PgConnection,
    ) -> anyhow::Result<BTreeMap<i64, Attempt>> {
        #[derive(sqlx::FromRow)]
        struct Row {
            id: Uuid,
            state: String,
            lapsed: bool,
            overdue: bool,
            cancel_requested: bool,
            failure: String,
        }
        // Attempts whose row is gone.
        let mut attempts: BTreeMap<i64, Attempt> = (1..)
            .zip(&self.attempts)
            .map(|(number, (_, generation, pool))| {
                let attempt = Attempt {
                    generation: generation.clone(),
                    pool: pool.clone(),
                    phase: "rejected".to_owned(),
                    lapsed: false,
                    overdue: false,
                    cancel_requested: false,
                    failure: String::new(),
                };
                (number, attempt)
            })
            .collect();
        let rows: Vec<Row> = sqlx::query_as(
            "SELECT id, state, lease_expires_at <= now() AS lapsed, \
                COALESCE(execution_deadline <= now(), false) AS overdue, \
                cancel_requested_at IS NOT NULL AS cancel_requested, \
                COALESCE(failure_kind, '') AS failure \
             FROM attempts",
        )
        .fetch_all(conn)
        .await?;
        for row in rows {
            let attempt = attempts
                .get_mut(&self.attempt_number(row.id)?)
                .context("unknown attempt row")?;
            attempt.phase = row.state;
            attempt.lapsed = row.lapsed;
            attempt.overdue = row.overdue;
            attempt.cancel_requested = row.cancel_requested;
            attempt.failure = row.failure;
        }
        Ok(attempts)
    }

    async fn pool_rows(&self, conn: &mut PgConnection) -> anyhow::Result<BTreeMap<String, Pool>> {
        let rows: Vec<(Uuid, bool, i32, i32)> =
            sqlx::query_as("SELECT id, ready, total_slots, claimed_slots FROM device_pools")
                .fetch_all(conn)
                .await?;
        let mut pools: BTreeMap<_, _> = POOLS.map(|name| (name.to_owned(), Pool::default())).into();
        for (id, ready, total, claimed) in rows {
            let pool = Pool {
                known: true,
                ready,
                total,
                claimed,
            };
            pools.insert(self.pool_name(id)?, pool);
        }
        Ok(pools)
    }
}

impl QueueDriver {
    fn new() -> Self {
        Self {
            database: None,
            fixture: None,
            outcome: String::new(),
        }
    }

    fn start(&mut self) -> anyhow::Result<()> {
        if self.database.is_none() {
            let runtime = Runtime::new()?;
            let harness = runtime.block_on(Harness::new())?;
            // Every step commits, and nothing has to survive a crash of the test container.
            for statement in [
                "ALTER SYSTEM SET synchronous_commit = off",
                "SELECT pg_reload_conf()",
            ] {
                runtime.block_on(sqlx::query(statement).execute(harness.pool()))?;
            }
            self.database = Some(Database { runtime, harness });
        }
        let database = self.database.as_ref().context("no database")?;
        let fixture = Fixture::new(database.harness.pool());
        self.fixture = Some(database.runtime.block_on(fixture)?);
        Ok(())
    }

    /// Runs one event against the current trace's rows and keeps the answer.
    fn run<T: Into<String>>(
        &mut self,
        event: impl AsyncFnOnce(&mut Fixture, &PgPool) -> anyhow::Result<T>,
    ) -> anyhow::Result<()> {
        let database = self.database.as_ref().context("no database")?;
        let fixture = self
            .fixture
            .as_mut()
            .context("the trace did not start with init")?;
        let pool = database.harness.pool();
        self.outcome = database.runtime.block_on(event(fixture, pool))?.into();
        Ok(())
    }
}

impl Drop for QueueDriver {
    fn drop(&mut self) {
        let Some(Database { runtime, harness }) = self.database.take() else {
            return;
        };
        let cleanup = runtime.block_on(async {
            harness.teardown().await?;
            support::reap_shared_container().await
        });
        if let Err(error) = cleanup {
            eprintln!("failed to remove the test database: {error:#}");
        }
    }
}

impl Driver for QueueDriver {
    type State = SpecState;

    fn step(&mut self, step: &Step) -> Result {
        switch!(step {
            init => {
                self.start()?;
                "init".clone_into(&mut self.outcome);
            },
            lease(generation: String, pool: String) => {
                self.run(async |queue, db| queue.lease(db, &generation, &pool).await)?;
            },
            confirmRunning(number: i64) => {
                self.run(async |queue, db| queue.confirm_running(db, number).await)?;
            },
            heartbeat(number: i64) => {
                self.run(async |queue, db| queue.heartbeat(db, number).await)?;
            },
            lapseLease(number: i64) => self.run(async |queue, db| {
                let statement = "UPDATE attempts SET lease_expires_at = now() - interval '1 second' \
                     WHERE id = $1";
                queue.pass(db, number, statement).await?;
                Ok("clock")
            })?,
            overrun(number: i64) => self.run(async |queue, db| {
                let statement = "UPDATE attempts SET execution_deadline = now() - interval '1 second' \
                     WHERE id = $1 AND execution_deadline IS NOT NULL";
                queue.pass(db, number, statement).await?;
                Ok("clock")
            })?,
            sweepLeases => self.run(async |queue, db| {
                queue.sweep_leases(db).await?;
                Ok("swept")
            })?,
            sweepDeadlines => self.run(async |queue, db| {
                queue.sweep_deadlines(db).await?;
                Ok("swept")
            })?,
            sweepCancellations => self.run(async |queue, db| {
                queue.sweep_cancellations(db).await?;
                Ok("swept")
            })?,
            result(number: i64) => {
                self.run(async |queue, db| queue.result(db, number).await)?;
            },
            reportFailure(number: i64, kind: String) => {
                self.run(async |queue, db| queue.report_failure(db, number, &kind).await)?;
            },
            rejectLease(number: i64) => {
                self.run(async |queue, db| queue.reject_lease(db, number).await)?;
            },
            cancel(generation: String) => {
                self.run(async |queue, db| queue.cancel(db, &generation).await)?;
            },
            acknowledgeCancel(number: i64) => {
                self.run(async |queue, db| queue.acknowledge_cancel(db, number).await)?;
            },
            expire(generation: String) => {
                self.run(async |queue, db| queue.expire(db, &generation).await)?;
            },
            reportReady(pool: String) => self.run(async |queue, db| {
                queue.report(db, &pool, Some(true)).await?;
                Ok("reported")
            })?,
            reportDown(pool: String) => self.run(async |queue, db| {
                queue.report(db, &pool, Some(false)).await?;
                Ok("reported")
            })?,
            reportAbsent(pool: String) => self.run(async |queue, db| {
                queue.report(db, &pool, None).await?;
                Ok("reported")
            })?,
        })
    }
}

impl State<QueueDriver> for SpecState {
    fn from_driver(driver: &QueueDriver) -> Result<Self> {
        let database = driver.database.as_ref().context("no database")?;
        let fixture = driver
            .fixture
            .as_ref()
            .context("the trace did not start with init")?;
        let world = fixture.world(database.harness.pool());
        Ok(Self {
            world: database.runtime.block_on(world)?,
            outcome: driver.outcome.clone(),
        })
    }
}

// The seed is fixed so that CI is reproducible. Change it locally to explore other traces.
#[quint_run(
    spec = "spec/queue.qnt",
    step = "replayStep",
    max_samples = 200,
    max_steps = 35,
    seed = "62"
)]
#[ignore = "requires Quint; run `npm --prefix crates/gpq/spec run mbt`"]
fn queue_follows_its_specification() -> impl Driver {
    QueueDriver::new()
}
