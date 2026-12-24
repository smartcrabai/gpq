// The Remote queue core (ADR 0002, ADR 0003, ADR 0005): Generations, their leased Attempts and
// the Execution Slots of the Device Pools, driven by the scheduler, Workers, the expiry sweeps and
// callers who cancel.
//
// One step is one committed PostgreSQL transaction of `gpq_remote::db`. `tests/queue_mbt.rs`
// replays traces of `replayStep` against those functions and compares the rows after every step.
// Interleavings inside a transaction are out of scope here; `tests/postgres.rs` covers them.
module queue {
  type GenId = str
  type PoolId = str
  // Attempts are numbered in creation order over the whole trace. 0 means "none".
  type AttemptNo = int

  type Generation = {
    phase: str,
    // Attempts that count against the retry limit.
    count: int,
    accepted: AttemptNo,
    // Pools that rejected a lease of this Generation before execution.
    rejected: Set[PoolId],
    failure: str,
  }

  type Attempt = {
    gen: GenId,
    pool: PoolId,
    // "rejected" is an Attempt whose row was deleted by a pre-execution rejection.
    phase: str,
    // The lease expiry is in the past.
    lapsed: bool,
    // The execution deadline is in the past.
    overdue: bool,
    cancelRequested: bool,
    failure: str,
  }

  type Pool = {
    // A row exists. Pools without any Attempt are deleted when their Worker stops advertising them.
    known: bool,
    ready: bool,
    total: int,
    claimed: int,
  }

  type World = {
    gens: GenId -> Generation,
    attempts: AttemptNo -> Attempt,
    pools: PoolId -> Pool,
  }

  pure val GENS = Set("g1", "g2", "g3", "g4")
  // Each Pool belongs to its own Worker, so a Pool also names the Worker.
  pure val POOLS = Set("p1", "p2")
  pure val MAX_ATTEMPTS = 3

  pure val LIVE = Set("leased", "running")
  pure val SETTLED = Set("succeeded", "failed", "cancelled", "expired")

  // One representative per class of ADR 0003's retry policy.
  pure val FAILURES = Set("backend_crashed", "transfer_failed", "invalid_input", "out_of_memory")
  pure val RETRYABLE = Set("backend_crashed", "transfer_failed", "out_of_memory", "lease_expired")

  var world: World
  // What the production function answered in the last step.
  var outcome: str

  // --- Pure transitions -------------------------------------------------------------------------

  pure def isLive(attempt: Attempt): bool = LIVE.contains(attempt.phase)

  pure def numbers(w: World): Set[AttemptNo] = w.attempts.keys()

  pure def excluded(w: World, gen: GenId): Set[PoolId] =
    w.gens.get(gen).rejected.union(
      numbers(w).filter(n => w.attempts.get(n).gen == gen and w.attempts.get(n).failure == "out_of_memory")
        .map(n => w.attempts.get(n).pool)
    )

  pure def release(w: World, pool: PoolId): World =
    { ...w, pools: w.pools.setBy(pool, p => { ...p, claimed: p.claimed - 1 }) }

  pure def retries(w: World, gen: GenId, kind: str): bool = and {
    RETRYABLE.contains(kind),
    w.gens.get(gen).count < MAX_ATTEMPTS,
    // Running out of memory excludes the Pool for this Generation only.
    or {
      kind != "out_of_memory",
      POOLS.exists(p => w.pools.get(p).ready and not(excluded(w, gen).contains(p))),
    },
  }

  // Settles a live Attempt that did not produce a result and decides about its Generation.
  pure def settle(w: World, number: AttemptNo, phase: str, kind: str): World = {
    pure val attempt = w.attempts.get(number)
    pure val closed = release(
      { ...w, attempts: w.attempts.setBy(number, a => { ...a, phase: phase, failure: kind }) },
      attempt.pool
    )
    pure val decision =
      if (w.gens.get(attempt.gen).phase == "cancelling") { phase: "cancelled", failure: "" }
      else if (retries(closed, attempt.gen, kind)) { phase: "queued", failure: "" }
      else { phase: "failed", failure: kind }
    { ...closed, gens: closed.gens.setBy(attempt.gen, g => { ...g, phase: decision.phase, failure: decision.failure }) }
  }

  // --- Actions ----------------------------------------------------------------------------------

  action init = all {
    world' = {
      gens: GENS.mapBy(_ => { phase: "queued", count: 0, accepted: 0, rejected: Set(), failure: "" }),
      attempts: Map(),
      pools: POOLS.mapBy(_ => { known: true, ready: true, total: 1, claimed: 0 }),
    },
    outcome' = "init",
  }

  action become(after: World, answer: str): bool = all {
    world' = after,
    outcome' = answer,
  }

  // `scheduler::try_assign`: claim a Slot, create the Attempt, mark the Generation running. The plan
  // may be stale, so every combination of Generation and Pool is possible.
  action lease(gen: GenId, pool: PoolId): bool = {
    val target = world.pools.get(pool)
    val generation = world.gens.get(gen)
    if (excluded(world, gen).contains(pool)) become(world, "excluded")
    else if (not(target.known) or target.claimed >= target.total) become(world, "no_slot")
    else if (generation.phase != "queued") become(world, "not_queued")
    else become({
      gens: world.gens.setBy(gen, g => { ...g, phase: "running", count: g.count + 1 }),
      attempts: world.attempts.put(numbers(world).size() + 1, {
        gen: gen, pool: pool, phase: "leased",
        lapsed: false, overdue: false, cancelRequested: false, failure: "",
      }),
      pools: world.pools.setBy(pool, p => { ...p, claimed: p.claimed + 1 }),
    }, "leased")
  }

  action confirmRunning(number: AttemptNo): bool = {
    val attempt = world.attempts.get(number)
    if (attempt.phase == "leased" and not(attempt.lapsed))
      become({ ...world, attempts: world.attempts.setBy(number, a => { ...a, phase: "running" }) }, "confirmed")
    else become(world, "refused")
  }

  action heartbeat(number: AttemptNo): bool = {
    val attempt = world.attempts.get(number)
    become(world, if (isLive(attempt) and not(attempt.lapsed)) "renewed" else "refused")
  }

  // Time passes without a renewing heartbeat.
  action lapseLease(number: AttemptNo): bool =
    become({ ...world, attempts: world.attempts.setBy(number, a => { ...a, lapsed: true }) }, "clock")

  // Time passes until the execution timeout.
  action overrun(number: AttemptNo): bool =
    become({ ...world, attempts: world.attempts.setBy(number, a => { ...a, overdue: true }) }, "clock")

  action sweepLeases = {
    val expired = numbers(world).filter(n => isLive(world.attempts.get(n)) and world.attempts.get(n).lapsed)
    val swept = expired.fold(world, (w, n) => settle(
      { ...w, attempts: w.attempts.setBy(n, a => { ...a, cancelRequested: true }) }, n, "lease_expired", "lease_expired"
    ))
    all {
      expired != Set(),
      become(swept, "swept"),
    }
  }

  action sweepDeadlines = {
    val late = numbers(world).filter(n => isLive(world.attempts.get(n)) and world.attempts.get(n).overdue)
    all {
      late != Set(),
      become(late.fold(world, (w, n) => settle(w, n, "failed", "execution_timed_out")), "swept"),
    }
  }

  // Re-sends the cancellation to the Workers of every live Attempt of a cancelling Generation.
  action sweepCancellations = {
    val waiting = numbers(world).filter(n => and {
      isLive(world.attempts.get(n)),
      world.gens.get(world.attempts.get(n).gen).phase == "cancelling",
    })
    all {
      GENS.exists(g => world.gens.get(g).phase == "cancelling"),
      become({ ...world, attempts: waiting.fold(world.attempts, (all_attempts, n) =>
        all_attempts.setBy(n, a => { ...a, cancelRequested: true })) }, "swept"),
    }
  }

  action result(number: AttemptNo): bool = {
    val attempt = world.attempts.get(number)
    if (attempt.phase == "succeeded") become(world, "replay")
    else if (not(isLive(attempt)) or attempt.lapsed) become(world, "stale")
    else {
      val closed = release(world, attempt.pool)
      become({ ...closed,
        attempts: world.attempts.setBy(number, a => { ...a, phase: "succeeded" }),
        gens: world.gens.setBy(attempt.gen, g => { ...g, phase: "succeeded", accepted: number }),
      }, "accepted")
    }
  }

  action reportFailure(number: AttemptNo, kind: str): bool = {
    val attempt = world.attempts.get(number)
    val settled = settle(world, number, "failed", kind)
    if (not(isLive(attempt))) become(world, "refused")
    else become(settled, if (settled.gens.get(attempt.gen).phase == "queued") "requeue" else "fail")
  }

  // The Worker cannot run the lease at all. This does not count as an Attempt.
  action rejectLease(number: AttemptNo): bool = {
    val attempt = world.attempts.get(number)
    if (attempt.phase != "leased" or attempt.lapsed or world.gens.get(attempt.gen).phase != "running")
      become(world, "refused")
    else {
      val closed = release(world, attempt.pool)
      become({ ...closed,
        attempts: world.attempts.setBy(number, a => { ...a, phase: "rejected" }),
        gens: world.gens.setBy(attempt.gen, g => { ...g,
          phase: "queued", count: g.count - 1, rejected: g.rejected.union(Set(attempt.pool)) }),
      }, "rejected")
    }
  }

  action cancel(gen: GenId): bool = {
    val phase = world.gens.get(gen).phase
    if (phase == "queued")
      become({ ...world, gens: world.gens.setBy(gen, g => { ...g, phase: "cancelled" }) }, "cancelled")
    else if (phase == "running")
      become({ ...world, gens: world.gens.setBy(gen, g => { ...g, phase: "cancelling" }) }, "cancelling")
    else become(world, "unchanged")
  }

  // Workers also acknowledge cancellations that were sent because a lease expired or a deadline
  // passed, so the Attempt may be over and the Generation may already run elsewhere. Only the
  // Attempt that still holds the lease speaks for its Generation.
  action acknowledgeCancel(number: AttemptNo): bool = {
    val attempt = world.attempts.get(number)
    if (not(isLive(attempt)) or world.gens.get(attempt.gen).phase != "cancelling") become(world, "refused")
    else {
      val closed = release(world, attempt.pool)
      become({ ...closed,
        attempts: world.attempts.setBy(number, a => { ...a, phase: "cancelled" }),
        gens: world.gens.setBy(attempt.gen, g => { ...g, phase: "cancelled" }),
      }, "cancelled")
    }
  }

  // No capable Pool exists for a Generation that waited for too long.
  action expire(gen: GenId): bool =
    if (world.gens.get(gen).phase == "queued")
      become({ ...world, gens: world.gens.setBy(gen, g => { ...g, phase: "expired" }) }, "expired")
    else become(world, "refused")

  // --- Capability reports -----------------------------------------------------------------------

  action reportReady(pool: PoolId): bool =
    become({ ...world, pools: world.pools.setBy(pool, p => { ...p, known: true, ready: true, total: 1 }) }, "reported")

  // The native child is gone, so the Pool advertises no Slot. A Slot that Remote already claimed
  // stays accounted for until its Attempt settles.
  action reportDown(pool: PoolId): bool =
    become({ ...world, pools: world.pools.setBy(pool, p => { ...p, known: true, ready: false, total: p.claimed }) },
      "reported")

  // The Worker no longer advertises the Pool. Its Attempts, live or not, must survive that.
  action reportAbsent(pool: PoolId): bool = {
    val used = numbers(world).exists(n =>
      world.attempts.get(n).pool == pool and world.attempts.get(n).phase != "rejected")
    if (used)
      become({ ...world, pools: world.pools.setBy(pool, p => { ...p, ready: false, total: p.claimed }) }, "reported")
    else
      become({ ...world,
        pools: world.pools.setBy(pool, _ => { known: false, ready: false, total: 0, claimed: 0 }),
        // Exclusions live as long as the Pool.
        gens: GENS.mapBy(g => { ...world.gens.get(g), rejected: world.gens.get(g).rejected.exclude(Set(pool)) }),
      }, "reported")
  }

  // --- Behaviours -------------------------------------------------------------------------------

  val liveAttempts = numbers(world).filter(n => isLive(world.attempts.get(n)))
  val deadAttempts = numbers(world).exclude(liveAttempts)
  def attemptsIn(phase: str): Set[AttemptNo] = numbers(world).filter(n => world.attempts.get(n).phase == phase)
  def generationsIn(phase: str): Set[GenId] = GENS.filter(g => world.gens.get(g).phase == phase)
  val freePools = POOLS.filter(p => world.pools.get(p).ready and world.pools.get(p).claimed < world.pools.get(p).total)
  // Attempts that lost their lease while their Generation went on and is now being cancelled.
  val overtakenAttempts = deadAttempts.filter(n => world.gens.get(world.attempts.get(n).gen).phase == "cancelling")

  action callerEvent = {
    nondet generation = GENS.oneOf()
    nondet pool = POOLS.oneOf()
    any { cancel(generation), lease(generation, pool) }
  }

  // Workers may send anything about any Attempt they ever had.
  action workerEvent = {
    nondet number = numbers(world).oneOf()
    nondet kind = FAILURES.oneOf()
    any {
      confirmRunning(number),
      heartbeat(number),
      result(number),
      rejectLease(number),
      acknowledgeCancel(number),
      reportFailure(number, kind),
    }
  }

  action poolEvent = {
    nondet pool = POOLS.oneOf()
    any { reportReady(pool), reportDown(pool), reportAbsent(pool) }
  }

  action sweep = any { sweepLeases, sweepDeadlines, sweepCancellations }

  // Every event with every argument: late, duplicate and refused ones included.
  action step = any {
    callerEvent,
    workerEvent,
    poolEvent,
    sweep,
    {
      nondet generation = GENS.oneOf()
      expire(generation)
    },
    {
      nondet number = liveAttempts.oneOf()
      lapseLease(number)
    },
    {
      nondet number = attemptsIn("running").oneOf()
      overrun(number)
    },
  }

  // `step`, weighted: most picks range over arguments that change something, and events that end a
  // Generation are rare, so that random traces get past the first Attempts.
  action replayStep = {
    nondet dice = 1.to(12).oneOf()
    pure val rarely = dice == 1
    pure val sometimes = dice <= 4
    any {
      {
        nondet generation = generationsIn("queued").oneOf()
        nondet pool = freePools.oneOf()
        // `any` makes traces record the chosen action instead of `replayStep`.
        any { lease(generation, pool) }
      },
      {
        nondet number = attemptsIn("leased").oneOf()
        any { confirmRunning(number), all { sometimes, rejectLease(number) } }
      },
      {
        nondet number = liveAttempts.oneOf()
        nondet kind = FAILURES.intersect(RETRYABLE).oneOf()
        any { lapseLease(number), heartbeat(number), all { sometimes, reportFailure(number, kind) } }
      },
      {
        nondet number = attemptsIn("running").filter(_ => sometimes).oneOf()
        any { overrun(number), result(number) }
      },
      sweep,
      {
        nondet pool = POOLS.filter(p => not(world.pools.get(p).ready)).oneOf()
        any { reportReady(pool) }
      },
      {
        nondet pool = POOLS.filter(p => sometimes and world.pools.get(p).claimed > 0).oneOf()
        any { reportDown(pool), reportAbsent(pool) }
      },
      {
        nondet number = overtakenAttempts.oneOf()
        any { acknowledgeCancel(number) }
      },
      {
        nondet number = liveAttempts.filter(_ => sometimes).oneOf()
        any { acknowledgeCancel(number) }
      },
      {
        nondet generation = generationsIn("running").filter(_ => sometimes).oneOf()
        any { cancel(generation) }
      },
      {
        nondet generation = generationsIn("queued").filter(_ => rarely).oneOf()
        any { expire(generation) }
      },
      all { sometimes, any { callerEvent, workerEvent, poolEvent } },
    }
  }

  // --- Invariants -------------------------------------------------------------------------------

  def liveOf(gen: GenId): Set[AttemptNo] = liveAttempts.filter(n => world.attempts.get(n).gen == gen)

  // A Generation that waits for a Worker has exactly one Attempt that can end the wait. No sweep
  // finds a running Generation without one.
  val activeHasOneLiveAttempt = GENS.forall(g =>
    if (Set("running", "cancelling").contains(world.gens.get(g).phase)) liveOf(g).size() == 1
    else liveOf(g) == Set())

  val slotsAreAccounted = POOLS.forall(p => and {
    world.pools.get(p).claimed == liveAttempts.filter(n => world.attempts.get(n).pool == p).size(),
    world.pools.get(p).claimed <= world.pools.get(p).total,
  })

  val acceptedIffSucceeded = GENS.forall(g => {
    val succeeded = numbers(world).filter(n =>
      world.attempts.get(n).gen == g and world.attempts.get(n).phase == "succeeded")
    if (world.gens.get(g).phase == "succeeded") succeeded == Set(world.gens.get(g).accepted)
    else succeeded == Set() and world.gens.get(g).accepted == 0
  })

  val attemptsAreBounded = GENS.forall(g => and {
    world.gens.get(g).count <= MAX_ATTEMPTS,
    world.gens.get(g).count == numbers(world).filter(n =>
      world.attempts.get(n).gen == g and world.attempts.get(n).phase != "rejected").size(),
  })

  val safety = and {
    activeHasOneLiveAttempt,
    slotsAreAccounted,
    acceptedIffSucceeded,
    attemptsAreBounded,
  }

  // --- Scenarios --------------------------------------------------------------------------------

  // The Worker of an expired lease acknowledges the cancellation it was sent for that reason, while
  // the Generation is being cancelled on another Worker.
  run lateAcknowledgementDoesNotSettleTest =
    init.then(lease("g1", "p1"))
      .then(lapseLease(1))
      .then(sweepLeases)
      .then(lease("g1", "p2"))
      .then(cancel("g1"))
      .then(acknowledgeCancel(1))
      .expect(outcome == "refused" and world.gens.get("g1").phase == "cancelling" and safety)
      .then(acknowledgeCancel(2))
      .expect(world.gens.get("g1").phase == "cancelled" and safety)

  run removedPoolKeepsItsAttemptTest =
    init.then(lease("g1", "p1"))
      .then(reportAbsent("p1"))
      .expect(world.pools.get("p1") == { known: true, ready: false, total: 1, claimed: 1 })
      .then(lease("g2", "p1"))
      .expect(outcome == "no_slot")
      .then(lapseLease(1))
      .then(sweepLeases)
      .expect(world.gens.get("g1").phase == "queued" and safety)

  run failedChildKeepsItsClaimTest =
    init.then(lease("g1", "p1"))
      .then(reportDown("p1"))
      .then(reportFailure(1, "backend_crashed"))
      .expect(outcome == "requeue" and world.pools.get("p1").claimed == 0 and safety)

  run threeAttemptsAtMostTest =
    init.then(3.reps(_ => lease("g1", "p1").then(lapseLease(numbers(world).size())).then(sweepLeases)))
      .expect(world.gens.get("g1").phase == "failed" and world.gens.get("g1").failure == "lease_expired")

  run rejectedLeaseDoesNotCountTest =
    init.then(lease("g1", "p1"))
      .then(rejectLease(1))
      .expect(world.gens.get("g1").count == 0)
      .then(lease("g1", "p1"))
      .expect(outcome == "excluded")
      .then(lease("g1", "p2"))
      .expect(outcome == "leased")
}
