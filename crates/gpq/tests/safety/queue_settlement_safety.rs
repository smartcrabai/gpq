//! Regression tests for Generations that could get stuck or be settled by the wrong Attempt
//! (ADR 0003, ADR 0005). `queue_mbt.rs` covers the order of whole transactions; the races here
//! happen between the statements of two concurrent ones.

use std::collections::BTreeMap;
use std::time::Duration as StdDuration;

use chrono::{DateTime, Duration, Utc};
use gpq_domain::{AttemptId, FailureKind, GenerationId, ShapeLimits, TenantId, WorkerId};
use gpq_remote::db::{attempts, generations, workers};
use sqlx::PgPool;
use uuid::Uuid;

use super::seed_lease;
use super::support::{
    AttemptSpec, Harness, hmac_digest, insert_attempt, insert_device_pool, insert_output_artifact,
    insert_worker,
};

/// One leased Attempt of a running Generation, on the only Slot of `pool-0`.
struct Leased {
    tenant: TenantId,
    worker: WorkerId,
    generation: GenerationId,
    attempt: AttemptId,
    now: DateTime<Utc>,
}

impl Leased {
    async fn new(db: &PgPool) -> anyhow::Result<Self> {
        let now: DateTime<Utc> = sqlx::query_scalar("SELECT now()").fetch_one(db).await?;
        let (tenant, worker, generation, attempt) =
            seed_lease(db, "running", "leased", now + Duration::seconds(45)).await?;
        Ok(Self {
            tenant: TenantId::from_uuid(tenant),
            worker: WorkerId::from_uuid(worker),
            generation: GenerationId::from_uuid(generation),
            attempt: AttemptId::from_uuid(attempt),
            now,
        })
    }

    async fn generation_state(&self, db: &PgPool) -> anyhow::Result<String> {
        Ok(
            sqlx::query_scalar("SELECT state FROM generations WHERE id = $1")
                .bind(self.generation.as_uuid())
                .fetch_one(db)
                .await?,
        )
    }

    async fn report(&self, db: &PgPool, pools: &[workers::PoolUpsert]) -> anyhow::Result<()> {
        let mut tx = db.begin().await?;
        workers::upsert_pools(&mut tx, self.tenant, self.worker, pools).await?;
        Ok(tx.commit().await?)
    }
}

/// Runs in its own transaction what a Worker's retryable `AttemptFailure` does.
async fn fail_retryably(
    conn: &mut sqlx::PgConnection,
    leased: &Leased,
) -> sqlx::Result<Option<(GenerationId, gpq_domain::RetryDecision)>> {
    attempts::record_failure_for_worker(
        conn,
        leased.tenant,
        leased.attempt,
        leased.worker,
        attempts::FailureDetails {
            kind: FailureKind::BackendCrashed,
            message: "crashed",
            worker_retry_hint: true,
        },
        leased.now,
    )
    .await
}

fn advertised(pool_key: &str, slots: u32) -> workers::PoolUpsert {
    workers::PoolUpsert {
        pool_key: pool_key.to_owned(),
        accelerator: "metal".to_owned(),
        accelerator_version: String::new(),
        ready: slots > 0,
        unready_reason: String::new(),
        total_slots: slots,
        resident_model_sha256: None,
        accelerator_memory_bytes: None,
        probes: BTreeMap::new(),
        model_hashes: Vec::new(),
        image_loras: Vec::new(),
        shape_limits: ShapeLimits {
            max_image_pixels: None,
            max_video_pixels: None,
            max_video_frames: None,
            max_steps: None,
        },
    }
}

/// `(pool_key, ready, total_slots, claimed_slots)` of every Pool of the Worker.
async fn pool_rows(db: &PgPool, leased: &Leased) -> anyhow::Result<Vec<(String, bool, i32, i32)>> {
    Ok(sqlx::query_as(
        "SELECT pool_key, ready, total_slots, claimed_slots FROM device_pools \
         WHERE worker_id = $1 ORDER BY pool_key",
    )
    .bind(leased.worker.as_uuid())
    .fetch_all(db)
    .await?)
}

/// Waits until another session of this database waits for a row lock.
async fn wait_for_blocked_session(db: &PgPool) -> anyhow::Result<()> {
    let deadline = tokio::time::Instant::now() + StdDuration::from_secs(10);
    loop {
        let blocked: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
             WHERE datname = current_database() AND wait_event_type = 'Lock')",
        )
        .fetch_one(db)
        .await?;
        if blocked {
            return Ok(());
        }
        anyhow::ensure!(
            tokio::time::Instant::now() < deadline,
            "the second transaction never waited for the first one"
        );
        tokio::time::sleep(StdDuration::from_millis(10)).await;
    }
}

/// A Worker acknowledges every `CancelRequest`, also the one sent because its lease expired. By
/// then the Generation may run elsewhere, and only that Attempt may end its cancellation.
#[tokio::test]
async fn late_acknowledgement_of_an_expired_attempt_does_not_settle_the_new_one()
-> anyhow::Result<()> {
    let harness = Harness::new().await?;
    let db = harness.pool();
    let old = Leased::new(db).await?;
    let mut tx = db.begin().await?;
    attempts::record_lease_expiry(&mut tx, old.tenant, old.attempt, old.now).await?;
    tx.commit().await?;

    let tenant = old.tenant.as_uuid();
    let (worker, device_pool) = (Uuid::now_v7(), Uuid::now_v7());
    insert_worker(
        db,
        tenant,
        worker,
        "second",
        &hmac_digest(&[8; 32], "2"),
        None,
    )
    .await?;
    insert_device_pool(db, tenant, device_pool, worker, "pool-1", 1, 0).await?;
    let attempt = insert_attempt(
        db,
        &AttemptSpec {
            attempt_number: 2,
            ..AttemptSpec::new(
                tenant,
                old.generation.as_uuid(),
                worker,
                device_pool,
                old.now + Duration::seconds(45),
            )
        },
    )
    .await?;
    sqlx::query("UPDATE generations SET state = 'cancelling', attempt_count = 2 WHERE id = $1")
        .bind(old.generation.as_uuid())
        .execute(db)
        .await?;

    let mut tx = db.begin().await?;
    let settled =
        attempts::acknowledge_cancel(&mut tx, old.tenant, old.attempt, old.worker, old.now).await?;
    tx.commit().await?;
    assert_eq!(settled, None);
    assert_eq!(old.generation_state(db).await?, "cancelling");

    let mut tx = db.begin().await?;
    let waiting = attempts::live_for_cancelling_generations(&mut tx, old.tenant, 10).await?;
    assert_eq!(waiting.len(), 1, "the new attempt must still be cancelled");
    let settled = attempts::acknowledge_cancel(
        &mut tx,
        old.tenant,
        AttemptId::from_uuid(attempt),
        WorkerId::from_uuid(worker),
        old.now,
    )
    .await?;
    tx.commit().await?;
    assert_eq!(settled, Some(old.generation));
    assert_eq!(old.generation_state(db).await?, "cancelled");
    harness.teardown().await
}

/// A cancellation that commits while a retryable failure is being settled must win: requeueing
/// finds the Generation `Cancelling`, and nothing else would ever finish it.
#[tokio::test]
async fn cancellation_during_a_retryable_failure_settles_the_generation() -> anyhow::Result<()> {
    let harness = Harness::new().await?;
    let db = harness.pool();
    let leased = Leased::new(db).await?;

    let mut cancelling = db.begin().await?;
    let (tenant, id, now) = (leased.tenant, leased.generation, leased.now);
    let requested = generations::cancel(&mut cancelling, tenant, id, now).await?;
    assert_eq!(requested, generations::CancelOutcome::Cancelling);

    let mut failing = db.begin().await?;
    let (decision, committed) = tokio::join!(
        async {
            let decision = fail_retryably(&mut failing, &leased).await?;
            failing.commit().await?;
            Ok::<_, anyhow::Error>(decision)
        },
        async {
            wait_for_blocked_session(db).await?;
            Ok::<_, anyhow::Error>(cancelling.commit().await?)
        }
    );
    committed?;
    assert_eq!(
        decision?,
        Some((leased.generation, gpq_domain::RetryDecision::Fail)),
        "the caller deletes the inputs of a settled generation"
    );
    assert_eq!(leased.generation_state(db).await?, "cancelled");
    harness.teardown().await
}

/// The mirror image: a cancellation that waits for the requeue of a failed Attempt applies to the
/// queued Generation instead of being lost.
#[tokio::test]
async fn cancellation_waiting_for_a_requeue_is_not_lost() -> anyhow::Result<()> {
    let harness = Harness::new().await?;
    let db = harness.pool();
    let leased = Leased::new(db).await?;

    let mut failing = db.begin().await?;
    fail_retryably(&mut failing, &leased).await?;

    let mut cancelling = db.begin().await?;
    let (cancelled, committed) = tokio::join!(
        async {
            let (tenant, id, now) = (leased.tenant, leased.generation, leased.now);
            let outcome = generations::cancel(&mut cancelling, tenant, id, now).await?;
            cancelling.commit().await?;
            Ok::<_, anyhow::Error>(outcome)
        },
        async {
            wait_for_blocked_session(db).await?;
            Ok::<_, anyhow::Error>(failing.commit().await?)
        }
    );
    committed?;
    assert_eq!(cancelled?, generations::CancelOutcome::Cancelled);
    assert_eq!(leased.generation_state(db).await?, "cancelled");
    harness.teardown().await
}

/// Renaming a Pool in the Worker's configuration, or a restart whose native child does not come
/// up, leaves the old Pool out of the next report. The Attempt it was running must stay visible to
/// the lease sweep, which retries it.
#[tokio::test]
async fn pool_that_is_no_longer_advertised_keeps_its_live_attempt() -> anyhow::Result<()> {
    let harness = Harness::new().await?;
    let db = harness.pool();
    let leased = Leased::new(db).await?;

    leased.report(db, &[advertised("renamed", 1)]).await?;
    assert_eq!(
        pool_rows(db, &leased).await?,
        [
            ("pool-0".to_owned(), false, 1, 1),
            ("renamed".to_owned(), true, 1, 0)
        ]
    );

    let later = leased.now + Duration::minutes(1);
    let mut tx = db.begin().await?;
    let expired = attempts::expired_leases(&mut tx, leased.tenant, later, 10).await?;
    assert_eq!(expired.len(), 1, "the sweep must find the attempt");
    attempts::record_lease_expiry(&mut tx, leased.tenant, leased.attempt, later).await?;
    tx.commit().await?;
    assert_eq!(leased.generation_state(db).await?, "queued");

    // Reports repeat; the drained Pool stays behind its Attempt history without any Slot.
    leased.report(db, &[advertised("renamed", 1)]).await?;
    assert_eq!(
        pool_rows(db, &leased).await?[0],
        ("pool-0".to_owned(), false, 0, 0)
    );
    harness.teardown().await
}

/// A Pool that produced an accepted result can go away without breaking the capability report.
#[tokio::test]
async fn pool_with_an_accepted_result_can_be_replaced() -> anyhow::Result<()> {
    let harness = Harness::new().await?;
    let db = harness.pool();
    let leased = Leased::new(db).await?;
    let (tenant, attempt, worker) = (leased.tenant, leased.attempt, leased.worker);
    let mut tx = db.begin().await?;
    let outcome = generations::accept_result(&mut tx, tenant, attempt, worker, leased.now).await?;
    assert_eq!(
        outcome,
        generations::AcceptOutcome::Accepted(leased.generation)
    );
    insert_output_artifact(
        &mut tx,
        tenant.as_uuid(),
        leased.generation.as_uuid(),
        attempt.as_uuid(),
        worker.as_uuid(),
    )
    .await?;
    tx.commit().await?;

    leased.report(db, &[advertised("renamed", 1)]).await?;
    assert_eq!(
        pool_rows(db, &leased).await?,
        [
            ("pool-0".to_owned(), false, 0, 0),
            ("renamed".to_owned(), true, 1, 0)
        ]
    );
    let accepted: Option<Uuid> =
        sqlx::query_scalar("SELECT accepted_attempt_id FROM generations WHERE id = $1")
            .bind(leased.generation.as_uuid())
            .fetch_one(db)
            .await?;
    assert_eq!(accepted, Some(attempt.as_uuid()));
    harness.teardown().await
}

/// A Pool nobody ever used leaves nothing behind.
#[tokio::test]
async fn unused_pool_is_deleted_when_it_is_no_longer_advertised() -> anyhow::Result<()> {
    let harness = Harness::new().await?;
    let db = harness.pool();
    let leased = Leased::new(db).await?;
    let used = advertised("pool-0", 1);
    leased
        .report(db, &[used.clone(), advertised("unused", 1)])
        .await?;
    leased.report(db, &[used]).await?;
    assert_eq!(
        pool_rows(db, &leased).await?,
        [("pool-0".to_owned(), true, 1, 1)]
    );
    harness.teardown().await
}

/// The native child died with an Attempt on it: the Worker reports no Slots while Remote still
/// counts the claim. The report must take effect, for this Pool and for the others in it.
#[tokio::test]
async fn capability_report_without_slots_is_accepted_while_a_slot_is_claimed() -> anyhow::Result<()>
{
    let harness = Harness::new().await?;
    let db = harness.pool();
    let leased = Leased::new(db).await?;

    let down = [advertised("pool-0", 0), advertised("pool-1", 1)];
    leased.report(db, &down).await?;
    assert_eq!(
        pool_rows(db, &leased).await?,
        [
            ("pool-0".to_owned(), false, 1, 1),
            ("pool-1".to_owned(), true, 1, 0)
        ]
    );

    let mut tx = db.begin().await?;
    fail_retryably(&mut tx, &leased).await?;
    tx.commit().await?;
    leased.report(db, &down).await?;
    assert_eq!(
        pool_rows(db, &leased).await?[0],
        ("pool-0".to_owned(), false, 0, 0)
    );
    harness.teardown().await
}
