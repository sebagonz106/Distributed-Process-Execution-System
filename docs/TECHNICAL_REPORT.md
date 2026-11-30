# DPES — Distributed Process Execution System
## Technical Report and User Manual

**Final Project — Distributed Systems (Computer Science, MATCOM, 4th Year)**  
**P17 — Distributed Build and Test Executor**  
**Repository:** https://github.com/sebagonz106/Distributed-Process-Execution-System  
**Branch:** `main`  
**Report Date:** November 29, 2026  
**Version:** `v1.0.1` (last green CI run: 46781695362, on the `v1.0.0` tag)

---

# Table of Contents

1. [Introduction and System Overview](#1-introduction-and-system-overview)
2. [Architecture and Design Decisions](#2-architecture-and-design-decisions)
3. [Implementation Status](#3-implementation-status)
4. [User Manual](#4-user-manual)
5. [Delivery and Future Work](#5-delivery-and-future-work)
6. [Conclusions and Recommendations](#6-conclusions-and-recommendations)
7. [Appendices](#7-appendices)

---

# 1. Introduction and System Overview

## 1.1 Purpose and Scope

Modern Continuous Integration (CI) systems transform a code review and a declarative workflow into dozens or hundreds of executable tasks. These tasks must model dependencies, isolation, artifact management, caching, and—critically—the distinction between **task failures** (the code is wrong) and **infrastructure failures** (network, hardware, OS).

**DPES (Distributed Process Execution System)** is a service that:
- Accepts build or test jobs with commands, dependencies, inputs, outputs, and resource requirements
- Dispatches tasks to workers that execute them in isolated environments
- Returns final status, logs, and artifacts to the client

The project implements **nine functional requirements (R1–R9)** derived from the course specification, each decomposed into features with priorities M (Must), S (Should), C (Could), W (Won't).

## 1.2 The Problem Domain

Traditional CI systems (GitHub Actions, Buildkite, GitLab CI, Jenkins) share common patterns:
- **Workflows/Jobs/Steps** hierarchy with explicit dependencies (`needs`)
- **Runners/Agents/Executors** that pull work and execute in isolation (VMs, containers)
- **Artifact storage** for passing files between steps and to users
- **Log streaming** for real-time visibility
- **Retry policies** often based on exit codes or agent loss
- **Caching** keyed by user-defined strings

DPES adopts these patterns but makes **fault-modeling explicit**: every retry, every classification, every confirmation point is implemented and testable, not delegated to the middleware. This is a course requirement: "every decision is justified with the failure model and the guarantees defended."

## 1.3 Functional Requirements (R1–R9)

| ID | Requirement | Summary |
|----|-------------|---------|
| **R1** | Job reception with dependencies | Trust boundary: full validation, atomic rejection, idempotent submission |
| **R2** | DAG planning | Topological order, cycle detection with path, ready-set dispatch, resource-aware placement, failure propagation, explicit state machine |
| **R3** | Isolated execution on workers | Fresh workspace per attempt, declared-only I/O, clean environment, process-group kill on timeout, per-worker containers |
| **R4** | Input/artifact transfer | Content-addressed store (SHA-256), client upload, verified placement, declared-output collection, inter-task artifact flow, client download |
| **R5** | Log recording and streaming | Stdout/stderr capture, incremental fragments during execution, offset-based query + live tail, survival after worker death, correlated event history |
| **R6** | Failure classification | Three classes: TASK (command failed), WORKER (executor/node died), NETWORK (communication failed). Pure classifier from evidence. Final state distinguishes task vs infrastructure failure. |
| **R7** | Lost confirmation handling | Execution identity, confirmation point (durable save before reply), idempotent save (first writer wins), reconciliation before retry, late/duplicate confirmations discarded, executor retries save, coordinator recovery after restart |
| **R8** | Retry policies by failure class | TASK: 0 retries; WORKER: immediate retries; NETWORK: exponential backoff with jitter. Per-task configurable budgets. Exhausted budget → final failure preserving class. |
| **R9** | Content-based caching | Action key = hash(command, env, inputs(path→digest), declared outputs, platform). Lookup before dispatch; on hit, task succeeds without execution. Only successes cached. Chained keys via dependency output digests. |

## 1.4 Technology Stack

| Layer | Technology | Rationale |
|-------|------------|-----------|
| Language | **Python 3.12** (image and CI) | Course requirement; standard library sufficient for almost everything. The client needs only the standard library and also runs on 3.13 |
| Distributed Substrate | **Ray 2.60.0** | Cluster membership, resource-aware placement, transport, node failure detection. Used *only* as substrate; control plane (ordering, classification, retries, confirmation, caching) is custom code |
| Containers | **Docker 29 / Docker Compose v2** | Reproducible deployment; 3-node cluster (1 control + 2 workers) on isolated network |
| Persistence | **SQLite** (stdlib) | Atomic transactions for "first writer wins"; one file per owner (coordinator journal, result store). Blobs and logs are plain files. All on the Docker volume `dpes-data` on the control node |
| Serialization | **JSON** (stdlib) | Explicit trust boundary; client needs only Python |
| Testing | **unittest** (stdlib) | Four levels: unit (pure modules, plus Linux-only sandbox and executor tests), integration (local Ray), end-to-end + fault injection (Docker cluster), host (real container kill, operational log trace) |
| CI/CD | **GitHub Actions** | On every push: unit tests and a coverage floor outside the container, then the cluster: unit as root, integration, and the clean-clone demonstration (example job, end-to-end cuts, host tests). A green push to `main` and every version tag publish the very image that passed, to GHCR |
| OS | Workers: **Linux** (containers). Development: Windows 11 + Docker Desktop; full verification also on Ubuntu 24.04 | Ray limited on Windows; all Ray-dependent code runs in containers |

## 1.5 System Guarantees (Failure Model)

The system defines **four safety properties (S)** that must *never* be violated and **one liveness property (L)** that must *eventually* hold:

| Guarantee | Description | Mechanism |
|-----------|-------------|-----------|
| **S1** | A task has at most one confirmed result per round | SQLite PK `(job, task, round)` in store; `INSERT OR IGNORE` |
| **S2** | A task never starts before all dependencies have confirmed success | Pure state machine (`scheduler.Job`): only launches dependents when all `needs` are `SUCCEEDED` |
| **S3** | Delivered blob content matches its SHA-256 digest | Verification at every hop: gateway on upload, store on save, executor on placement, client on download |
| **S4** | Cached result reused only for identical action key | Action key = SHA-256 of canonical JSON (command, env, inputs path→digest, declared outputs, platform, version). Cache index written in same transaction as success confirmation |
| **L1** | Every accepted job reaches a final state | Each attempt has queue deadline (1h) and run deadline (timeout+5s). Finite retry budgets per class. Coordinator recovers state after restart (Phase 8) |

**Execution Semantics (D12.8):** The *command* executes **at least once** (may repeat if executor dies before saving). The *result* is confirmed **at most once** per round (S1). The client observes a single result. External side effects (deploy, email) may repeat; tasks with such effects set infrastructure retries to zero to get "at most once."

## 1.6 Comparison with Reference Systems

| Aspect | GitHub Actions | Buildkite | HTCondor | DPES |
|--------|----------------|-----------|----------|------|
| Unit & Dependencies | Workflow → Jobs (`needs`) → Steps | Pipeline of steps (`depends_on`) | Jobs; DAG with DAGMan | Job → Tasks (`needs`) |
| Who Initiates Execution | Runner pulls work | Agent pulls work | Matchmaking between job ads and machine ads | Coordinator launches; Ray chooses node |
| Isolation | Fresh VM per job (hosted runners) | Whatever agent operator configures | Working dir per job; optional container | Fresh process workspace per attempt, in container workers |
| Logs | Live | Live, chunked | Files returned at end | Live, numbered fragments |
| Artifacts | Explicit upload/download | Agent publishes them | Input/output file transfer | Content-addressed store |
| Caching | User-chosen key | User mounts it | Not part of model | Automatic, by input content |
| Retries | Manual | Auto rules by exit code, incl. "agent lost" | Retries & relaunch on eviction | By failure class |

Closest architectural relative not in the list: **Bazel Remote Execution** (content-addressed store + action cache). Cited as additional reference. The full comparison, dimension by dimension and with sources, is in [ARCHITECTURE_COMPARISON.md](ARCHITECTURE_COMPARISON.md).

---

# 2. Architecture and Design Decisions

## 2.1 High-Level Component Diagram

```mermaid
flowchart LR
  CLI["Client CLI"]
  subgraph CTRL["Control Node"]
    GW["HTTP Gateway\npublished on 127.0.0.1:8000"]
    CO["Coordinator\nRay Actor"]
    ST["Blob & Result Store\nRay Actor"]
    LS["Log Store\nRay Actor"]
    VOL[("Volume dpes-data\nblobs + logs\n+ results.sqlite\n+ coordinator.sqlite")]
  end
  subgraph WK["Worker Nodes (2 × 2 CPU)"]
    EX["Attempt: Ray Task\nExecutor + Sandbox"]
  end
  CLI -- "HTTP + JSON" --> GW
  GW --> CO
  GW --> ST
  GW --> LS
  CO -- "launches attempt\nmax_retries=0" --> EX
  EX -. "start signal" .-> CO
  EX -- "inputs, outputs,\nconfirmed result" --> ST
  EX -- "numbered log\nfragments" --> LS
  ST --- VOL
  LS --- VOL
  CO --- VOL
```

The three actors are pinned to the control node, which declares no CPUs and therefore never runs a task. The coordinator and the log store are restarted by Ray if their process dies (`max_restarts=-1`); the coordinator then replays its journal (D14.3). The gateway is a plain `http.server` process that holds no state of its own.

## 2.2 Responsibility Division: Ray vs. Custom Code

| Responsibility | Ray | Custom | Notes |
|----------------|:---:|:------:|-------|
| Cluster membership & node-down notification | ✔ | | Used as *evidence*, not decision |
| Node selection with required resources | ✔ | | CPU, memory, named capabilities |
| Message & blob transport | ✔ | | Integrity verified by us via digest |
| Remote attempt execution | ✔ | | Ray task with `max_retries=0` |
| Dependency graph & ordering | | ✔ | No chaining of Ray results |
| Failure classification | | ✔ | From Ray exceptions + executor reports |
| Retries | | ✔ | Ray retries disabled |
| Confirmation & idempotency | | ✔ | Ray's automatic recomputation disabled |
| Task isolation | | ✔ | Process workspace, not container-per-task |
| Durable state, artifacts, logs | | ✔ | Ray object memory doesn't survive owner |
| Content-based caching | | ✔ | |

**Why this split (D02.1)?** Ray provides excellent cluster infrastructure but its built-in retries and recomputation hide failures. The course requires demonstrating R6–R9 with explicit mechanisms. Custom control plane makes every property testable and defensible.

## 2.3 Core Design Decisions

### D02.3 — Pure Coordinator Core Inside an Actor
The scheduling logic is a **pure state machine** (`scheduler.Job`) with no Ray, no clock, no disk: it receives *events* (job accepted, attempt finished, attempt failed with evidence, deadline expired) and returns *orders* (launch attempt, schedule retry, mark state). The Ray actor is a thin wrapper that feeds it and executes its orders.

**Why?** (1) An actor processes one message at a time → single owner of state, no locks (Lab3). (2) Core tests without cluster, deterministic, ms-scale. (3) Properties S1, S2 verified this way.

### D02.4 — Durable State in SQLite on Control Node
One SQLite file per owner (coordinator journal, store results) on a Docker volume. Blobs and logs are files.

**Why?** In-memory loses jobs on coordinator restart → R7 impossible. External service (Redis, Postgres) adds another failing participant. SQLite gives transactions = "first writer wins."

### D02.5 — Isolation via Process Workspace (Not Container-per-Task)
Fresh temp directory, clean env (only `PATH`, `LANG`, `HOME`, declared vars), own process group (SIGKILL on timeout), stdin=/dev/null, unprivileged user `100000+pid` per attempt.

**Why?** Container-per-task requires Docker socket in worker (larger attack surface) or container-in-container. Process isolation covers R3's three senses with stdlib.

### D02.7 — Content-Addressed Store on Control Node
Each blob saved as file named by its SHA-256, write-to-temp-then-rename. Ray actor serves it to gateway and executors.

**Why?** Ray object memory not durable. Shared volume only works if all nodes co-located (doesn't demonstrate R4). Custom store: writes idempotent by construction, end-to-end integrity verified, cache key comes free.

### D02.10 — Confirmation Protocol: Save Before Reply, Reconcile Before Retry

```
Coordinator          Executor              Store
   |                   |                    |
   |--- launch attempt -->|                    |
   |                   |--- fetch inputs --->|
   |                   |<-- inputs ----------|
   |                   |  run command        |
   |                   |--- put outputs ---->|
   |                   |<-- output digests --|
   |                   |--- save result ----->|  ← CONFIRMATION POINT
   |                   |<-- winner ----------|    (first writer wins)
   |<-- confirmation ----|                    |  (may be lost)
   |                   |                    |
   |--- timeout / failure                |
   |--- reconcile (query store) --------->|
   |<-- existing result ------------------|  ← ADOPTED, no re-execution
```

**Key rules (D12.1–D12.5):**
1. Executor saves **before** replying (confirmation point)
2. Save is `INSERT OR IGNORE` in transaction → always returns winner
3. Executor retries save 3× (0.5, 1, 2s) with same key
4. Coordinator **always queries store before retrying** on infrastructure failure
5. Late/duplicate confirmations ignored; other attempt's winner returned

### D09.1 — Pure Classifier: Evidence → {TASK, WORKER, NETWORK}

| Evidence Observed by Coordinator | Class |
|----------------------------------|-------|
| `TaskResult` not success (exit≠0, timeout, missing output, resource limit) | `TASK` |
| `ExecutorFailure(WORKSPACE_FAILED)` | `WORKER` |
| Other `ExecutorFailure` (input, digest, upload, save) | `NETWORK` |
| Coordinator deadline expired (queue or run) | `NETWORK` |
| Any Ray exception (`WorkerCrashedError`, `NodeDiedError`, etc.) | `WORKER` |

**Why three classes?** The course asks to distinguish "task failure" from "infrastructure failure," and within infrastructure, "worker" from "network." Coordinator cannot *observe* cause (Lab1: crash, slowness, partition look identical); only classify by evidence. `TASK` vs infra is the reliable distinction (changes decision: don't retry vs retry). `WORKER` vs `NETWORK` only changes *how* to retry; both go through reconciliation first, so system is correct even if label is wrong.

### D09.4 — Per-Attempt Deadlines with Start Signal
Ray doesn't notify about paused/incommunicado workers (D06.14); coordinator's own deadline is the only signal.

**Two deadlines per attempt:**
- **Queue deadline:** launch → start signal (1h). Prevents attempt stuck in Ray queue from expiring without running.
- **Run deadline:** start signal → timeout+5s. Sandbox kills command at timeout; silence past margin = infrastructure failure.

### D09.3 — Exponential Backoff "By Half" for NETWORK
Before NETWORK retry *n* (from 0): wait uniform in `[cap/2, cap]` where `cap = min(30, 1·2ⁿ)` seconds.

**Why?** No jitter → simultaneous retries reload failed network (Lab4). Full jitter → wait can shrink. Half-jitter → each wait ≥ previous while cap doubles (covers default 4 retries). Past 30s cap, waits in `[15,30]` may shrink—acceptable.

### D14.1 — Coordinator Recovery via Write-Ahead Journal
Coordinator state = function of calls to its state machine. Journal in `/var/lib/dpes/coordinator.sqlite`: one row per call (`accepted`, `running`, `result`, `failure`). On restart, Ray recreates actor (`max_restarts=-1`); constructor replays journal. In-flight attempts: no `running` → launch now; has `running` → reconcile, else `WORKER` with reason "coordinator restart" (consumes budget).

**Why not snapshot/pickle?** Snapshot = second state model to maintain. Pickle = binds disk format to class internals, executes code on load (D12.1 chose JSON for same reason). Journal = minimal, rebuilds with same code, deterministic (per-job RNG seeded by job_id).

---

# 3. Implementation Status

## 3.1 Summary Metrics

| Metric | Value |
|--------|-------|
| Phases Completed | **9 of 9** (Phase 8 closed with cut C8 and version `v1.0.0`) |
| Requirements Met | **9 of 9** (R1–R9 all fulfilled) |
| Requirements Pending | **None** — R5 closed at C4, R9 closed at C7 |
| Python Code | 15 modules, ~3,600 lines |
| Total Tests | **526** (425 unit, 55 integration, 37 end-to-end, 9 host) |
| CI Status | Green on GitHub (run 46775176933, `4aa3e0a`), clean-clone demonstration and image publishing included |
| Verified Outside CI | Ubuntu 24.04 workstation: every suite plus a manual demonstration ([plan/18](../plan/18-fase-8-verificacion-y-entrega.md)) |
| Schedule Advance | 7 phases planned Nov 16–28 → closed Nov 15–27 |

## 3.2 Requirement Traceability

| Req | Status | Phases | Cut Demonstrating | CI Evidence |
|-----|--------|--------|-------------------|-------------|
| R1 | ✅ | 1, 2 | C2 | 43736551521 |
| R2 | ✅ | 2 | C2 | 43736551521 |
| R3 | ✅ | 1, 3 | C1, C3 | 43732301774; 43791223473 |
| R4 | ✅ | 3 | C3 | 43791223473 |
| R5 | ✅ | 1, 4 | C4 | 43807400756 |
| R6 | ✅ | 5 | C5 | 43740571857 |
| R7 | ✅ | 6, 8 (F7.7) | C6, C8 (part) | 43807400756; 44005921209 |
| R8 | ✅ | 5 | C5 | 43740571857 |
| R9 | ✅ | 7 | C7 | 44005921209 |

The run numbers record when each cut first passed. Every cut is re-run on each push; the latest green run is 46775176933.

## 3.3 Completed Phases Detail

### Phase 0 — Foundations & Ray Experiment (Closed Nov 15)
Package `dpes`, contracts in `messages.py`, Docker image, compose (1 head + 2 workers), CI (unit + build), **Ray failure experiment**. Key finding (D06.14): Ray **does not notify** about paused/incommunicado workers; coordinator's own deadline is the only signal.

### Phase 1 — Single Task End-to-End (Closed Nov 15)
`spec.py` (single task), `scheduler.py` (minimal states), `gateway.py` (POST/GET), `cli.py` (submit/status/wait), `coordinator.py` (async actor pinned to head), `sandbox.py` (isolation), `executor.py` (Ray task + output capture). Key decisions: validation rejects unknown fields + returns all errors (D07.2); states `PENDING`→`RUNNING`→`SUCCEEDED/FAILED/ERROR` (D07.4); deterministic execution ID `<job>/<task>/<round>/<attempt>` (D07.5); unknown/duplicate events ignored (D07.6); async coordinator with injected executor (D07.7); state in memory until Phase 8 (D07.8); gateway `http.server` no Ray (D07.9); CLI distinct exit codes per final state (D07.10); `PYTHONPATH=/app` in image (D07.11); executor contract returns `TaskResult` or `ExecutorFailure` (D07.12); `output_tail` 64 KiB (D07.14); sandbox: fresh dir, clean env, process group, unprivileged user (D07.15–D07.16); executor knows no Ray (D07.17); gateway only on 127.0.0.1 (D07.18); `init: true` in containers (D07.19).

### Phase 2 — DAG & Resources (Closed Nov 15)
`needs`, `resources`, `dag.py`, ready-set dispatch, dependent omission, unschedulable rejection. Decisions: `needs` list + `resources` (cpu, memory_mb, named capabilities) (D08.1); cycle detection names cycle path (D08.2); resource translation to Ray + reject if no live node satisfies (D08.3); ready-set dispatch; `READY` not adopted (D08.4); failure skips transitive dependents → `SKIPPED` (D08.5); in-flight limit (F2.6, S) deferred (D08.6); `dag.py` independent of `spec.py` (D08.7); parallelism evidence from task timestamps (D08.8); state machine advances via dependents, not full scan (D08.9).

### Phase 3 — Inputs & Artifacts (Closed Nov 15, Person B)
`hashing.py`, `cas.py`, `BlobStore` actor on control node (volume `dpes-data`), `inputs`/`outputs` per task, inter-dep artifacts, `PUT`/`GET /blobs`, `artifacts` CLI. Decisions: `inputs` list → client converts to path→digest map; `outputs` list of paths (D11.1); relative, canonical, no `..` paths (D11.2); dependency outputs auto-placed (D11.3); `sha256:<hex>` verified at every hop (D11.4); disk store behind actor (D11.5); only declared outputs, never via symlink (D11.6); entire workspace owned by attempt user (D11.7); manifest in job view, CLI `artifacts` downloads (D11.8); incremental upload (F4.7, S) and OS limits (F3.6, S) not done (D11.9); permissions not transferred (D11.10); killed attempt leaves workspace (D11.11).

### Phase 4 — Live Logs & Event History (Closed Nov 20, Person B)
`logstore.py` (LogStore actor), executor emission, gateway log API, CLI `logs`, scheduler events. Decisions: numbered fragments (D02.8); worker death survival; pure modules don't log (D10.4); never log env or command output (D10.6); Ray deduplication disabled (D10.7). Cut C4: `logs -f` live, logs survive worker kill, event history served.

### Phase 5 — Failure Classification & Retries (Closed Nov 15, advanced)
`failures.py` (classifier + waits), per-task `retries`, `RETRY_WAIT`, attempt history in view, queue/run deadlines, injectable faults (`DPES_FAULT`). Decisions: pure classifier table (D09.1); policy per class (D09.2): TASK 0, WORKER 3 immediate, NETWORK 4 exp-backoff-half-jitter (D09.3); per-class budgets configurable per task; queue deadline 1h + run deadline timeout+5s with start signal (D09.4); `RETRY_WAIT` observable (D09.5); attempt history in view (D09.6); injectable faults from inside with `DPES_FAULT_INJECTION=1` (D09.7); closes D07.13 (D09.8); avoid-suspect-node (F8.4, C) not done (D09.9); deadline expiry signaled via private exception, not confused with executor return (D09.10).

### Phase 6 — Lost Confirmation (Closed Nov 16, Person A)
`store.py` (SQLite results + coordinator journal), confirmation point in executor, reconciliation in coordinator, injectable `lose-ack`, `Idempotency-Key`. Decisions: results in SQLite PK `(job, task, round)`, `INSERT OR IGNORE` → first writer wins (D12.1); executor saves before reply, including command failures (D12.2); executor retries save 3× same key (D12.3); coordinator reconciles before retry (D12.4); state machine resolves attempt with foreign result (adopted or winner) (D12.5); `lose-ack` = executor saves then dies without reply (D12.6); `Idempotency-Key` on `POST /jobs`, client retries 3× (D12.7); guarantees S1 via PK; command at-least-once, result at-most-once (D12.8).

### Phase 7 — Content-Based Caching (Closed Nov 27, Person B)
`hashing.py` (action key), `store.py` (cache index), `scheduler.py` (cache hit transition), `spec.py` (`cache: false`), `coordinator.py` (pre-dispatch lookup + `_Client.wait()`), `gateway.py` (log fallback to `cached_from`), `cas.py` (`get_size`), `cli.py` (`cache-stats`). Decisions: action key = SHA-256 of canonical JSON (D16.1); cache index in results table with partial index (D16.2); cache hit = task SUCCEEDED without attempt, pops `_running` before nulling `execution_id` (D16.3); `cached_from` in view, `cache_stats` with hits/misses/bytes_saved (D16.8); journal `cache_hit`/`cache_miss` for replay (D16.5); gateway serves original log on hit (D16.6); `cache: false` opt-out (D16.4). Cut C7: 55 integration tests + 3 e2e tests pass.

### Phase 8 Part A — Coordinator Recovery (Closed Nov 16, Person A)
Journal in SQLite `/var/lib/dpes/coordinator.sqlite` (D14.1); write journal before effect (D14.2); Ray restarts actor, constructor replays (D14.3); in-flight handling (D14.4); client treats 503 as no answer (D14.5); guarantees L1 holds across restart; idempotency keys survive (D14.6).

### Phase 8 Part B — Verification & Delivery (Closed Nov 29)
Full verification on a Linux workstation outside CI (Ubuntu 24.04, plan/18 §3): every suite green and a manual demonstration of the distributed build, artifacts, chained cache keys and one injected fault per class. The image now builds on slow links: pip's read timeout and retries are raised as build arguments, which the image does not keep (D18.1). The client's exit codes no longer overlap a job's outcome (D18.3). The clean-clone demonstration is one command, `scripts/demo.py`, which CI runs on every push (T6, D18.4), and CI publishes the image it tested (T3, D18.5). A README in English, with a Spanish version linked from its first line, presents the project and points to this report (D18.6). The delivered version is `v1.0.0`, an annotated tag on the commit that closes the phase (D18.7); its CI run publishes `v1.0.0` and `latest`. Evidence for every criterion of cut C8 is in plan/18 §9.

## 3.4 Module Map (15 modules, ~3,600 lines)

| Module | Lines | Role | Pure (no Ray/disk/clock) | Track |
|--------|------:|------|:------------------------:|:-----:|
| `messages.py` | 91 | Contracts between components (frozen Phase 1) | ✔ | A |
| `spec.py` | 281 | Job format, validation, resources | ✔ | A |
| `dag.py` | 35 | Iterative cycle detection | ✔ | A |
| `failures.py` | 57 | Classifier & retry waits | ✔ | A |
| `scheduler.py` | 404 | Job state machine (incl. cache and event feed) | ✔ | A |
| `hashing.py` | 66 | SHA-256 digests, action key | ✔ | B |
| `coordinator.py` | 698 | Coordinator, blob/result store and log store actors; deadlines, reconciliation, recovery | | A |
| `gateway.py` | 419 | HTTP API & trust boundary, log follow and byte ranges | | A |
| `cli.py` | 293 | Client: submit, status, wait, artifacts, logs, cache-stats | | A |
| `executor.py` | 411 | One attempt: inputs, command, log emission, outputs, confirmation | | B |
| `sandbox.py` | 120 | Command isolation | | B |
| `cas.py` | 63 | Blobs on disk, atomic write | | B |
| `store.py` | 260 | SQLite confirmed results, cache index + coordinator journal | | A |
| `log.py` | 56 | Operational log format & config | | A |
| `logstore.py` | 326 | Task logs: numbered fragments per attempt, tail, size ceiling, retention | | B |

Six pure modules test on Windows without cluster. HTTP API: `POST /jobs` (optional `Idempotency-Key`), `GET /jobs/{id}`, `PUT`/`GET /blobs/{digest}`, `GET /jobs/{id}/events`, `GET /jobs/{id}/tasks/{task}/logs` (§4.5).

## 3.5 Job Execution Flow

1. Client uploads inputs by digest, submits job with idempotency key; retries with same key if no answer.
2. Gateway validates structure, deps, cycles, paths; adapter rejects what no live node can run or refs missing blobs. All rejections = `400` with all errors.
3. Coordinator creates job and, for each ready task, looks up its action key: a hit settles the task without running it; a miss launches an attempt with resources translated to Ray.
4. On worker: wrapper signals start (run deadline begins), executor places & verifies inputs, runs command in sandbox while streaming its output to the log store, uploads declared outputs, **saves result before replying**. Returns winner.
5. Coordinator receives result or failure. On failure without result, queries store first; if result saved, adopts it. Else classifies & retries within class budget or terminates task, skipping dependents.
6. Job ends `SUCCEEDED`, `FAILED` (task failed), or `ERROR` (infra failed); `wait` exits 0/1/2. Client downloads artifacts verifying digests.

## 3.6 Verification & Quality

| Level | Tests | Scope | Execution |
|-------|-------|-------|-----------|
| **Unit** | 425 on Linux (367 on Windows, where sandbox and executor tests are skipped; 2 more need root) | spec, dag, failures, scheduler, hashing, messages, store, cas, gateway, cli, log, logstore, sandbox, executor | `python3 -m unittest discover -s tests/unit`; as root inside the container in CI |
| **Integration** | 55 | Coordinator + test executor + stores on local Ray: cache, recovery, deadlines, log store | `docker compose exec -T head python -m unittest discover -s tests/integration` |
| **End-to-End (Cuts)** | 37 | C0–C7 and the coordinator restart (C8, part F7.7) via the real gateway | `docker compose exec -T head python -m unittest discover -s tests/e2e` |
| **Host (Real Docker)** | 9 | Real worker kill, log trace of a job | `python3 -m unittest discover -s tests/host` |

CI also enforces a coverage floor of 90% on `logstore.py` and `scheduler.py`, the log store and the state machine that writes the event feed; both stood at 100% when the floor was set (plan/15).

**Verification outside CI.** The whole pipeline was run by hand on an Ubuntu 24.04 workstation (Docker 29.1.3, Compose 2.40.3, Python 3.12.3): every suite green, plus a manual walk through the user manual. That walk showed the two compilations of the demonstration job running 5 ms apart on different workers, a resubmission served entirely from cache (4 hits, no executor started), a comment-only change rebuilding one object whose unchanged digest kept the link step cached, and one injected fault per class classified and retried as designed, including a lost confirmation adopted without re-running the command. Details in [plan/18](../plan/18-fase-8-verificacion-y-entrega.md) §3.

**Real bugs caught by tests before delivery:**
- Lost exception in actor background task left jobs `RUNNING` forever (D07.12)
- Exponential backoff growth guarantee only held until 30s cap (D09.3)
- Deadline expiry confused with executor return value (D09.10)
- Gateway logger discarded when started via `python -m` (D10.8)
- Race reading `/proc` made sandbox test flaky (plan/07 §3)

---

# 4. User Manual

## 4.1 Prerequisites

- **Docker Engine 29+ with Compose v2**, running. Docker Desktop on Windows and macOS; on Linux, for example the Ubuntu packages `docker.io` and `docker-compose-v2`.
- **Python 3.12 or newer** for the client. It uses only the standard library: nothing is installed on the host, and Ray lives only inside the image.
- **Git**, to clone the repository.
- **Linux only:** to call `docker` without `sudo`, the user must belong to the `docker` group, which is equivalent to root on that machine. The host tests (§4.10) need it.

The whole cluster and every test suite run on a machine with 7 GiB of RAM. The first build downloads the base image, gcc and Ray; on a slow link, see §4.9.

## 4.2 Quick Start

Commands are shown with `python3` (Linux, macOS). On Windows use the `py` launcher instead.

```bash
# Clone and enter
git clone https://github.com/sebagonz106/Distributed-Process-Execution-System
cd Distributed-Process-Execution-System

# Build the image and start the cluster; --wait returns once the containers are up
docker compose -f docker/compose.yaml up -d --build --wait

# Submit the demo job (compiles a small C program)
python3 -m dpes.cli submit examples/hola/job.json
# → prints the job id (32 hexadecimal characters)

# Wait for completion (blocks until done)
python3 -m dpes.cli wait <job_id>
# Exit codes: 0=SUCCEEDED, 1=FAILED, 2=ERROR (see §4.4)

# Download the artifacts of the task `link` (verifies digests) and run the binary
python3 -m dpes.cli artifacts <job_id> link <destination_folder>
chmod +x <destination_folder>/hola && <destination_folder>/hola
# → hola, mundo   (file permissions are not transferred, D11.10)

# Shutdown; the volume dpes-data (jobs, blobs, logs, cache) persists
docker compose -f docker/compose.yaml down
# ... or remove it as well, which deletes every job and the cache
docker compose -f docker/compose.yaml down -v
```

Submitting the same job again finishes at once: every task is served from the content cache (§4.6, `cache_stats`).

### One-Command Demonstration

From the root of a fresh clone, one command builds the image, starts the cluster, runs the example job as above (submit, wait, download and run the binary, resubmit and see the cache), and then every functional cut: the end-to-end tests inside the control node and the host tests outside it (D18.4).

```bash
python3 scripts/demo.py
```

It stops at the first step that fails, with a non-zero exit code, and leaves the cluster running. The resubmission must be served entirely from the cache, or the demonstration fails. On a machine that already ran the example, the first submission is served from the cache too: the volume `dpes-data` keeps the results of earlier runs. The binary is run only on a Linux host, where the containers share the host's architecture; elsewhere the job's own `test` task has already run it on a worker. CI runs this same script on every push, from its clean checkout.

### Using the Published Image

CI publishes the image that passed every suite to `ghcr.io/sebagonz106/distributed-process-execution-system`: the tag `main` follows the main branch, and each version tag `vX.Y.Z` is published with `latest` (D18.5). To run the cluster without building, pull it, give it the name the compose file uses, and start without `--build`:

```bash
docker pull ghcr.io/sebagonz106/distributed-process-execution-system:v1.0.0
docker tag ghcr.io/sebagonz106/distributed-process-execution-system:v1.0.0 dpes:dev
docker compose -f docker/compose.yaml up -d --wait
```

A new GHCR package is private until its owner makes it public in the package settings; once public, it can be pulled without logging in.

## 4.3 Job Specification Format (`job.json`)

```json
{
  "tasks": {
    "compile-main": {
      "command": ["gcc", "-c", "main.c", "-o", "main.o"],
      "inputs": ["main.c", "greet.h"],
      "outputs": ["main.o"],
      "resources": {"cpu": 1},
      "timeout_s": 60,
      "retries": {"task": 0, "worker": 3, "network": 4}
    },
    "link": {
      "command": ["gcc", "main.o", "greet.o", "-o", "hola"],
      "needs": ["compile-main", "compile-greet"],
      "outputs": ["hola"]
    },
    "test": {
      "command": ["sh", "-c", "chmod +x hola && ./hola | grep -x 'hola, mundo'"],
      "needs": ["link"]
    }
  }
}
```

### Field Reference

| Field | Level | Required | Description |
|-------|-------|----------|-------------|
| `tasks` | Job | Yes | Map `task_name` → task spec. Names: 1–64 of `[A-Za-z0-9_.-]` |
| `command` | Task | Yes | Non-empty list of strings (argv). First element = program. Use `["sh","-c","..."]` for shell. |
| `env` | Task | No | Map `VAR` → `string`. Default `{}`. |
| `timeout_s` | Task | No | Seconds >0, ≤86400. Default 600. |
| `needs` | Task | No | List of task names in same job. No cycles. Default `[]`. |
| `resources` | Task | No | Map: `cpu` (float>0), `memory_mb` (int>0), custom capabilities (e.g., `"gcc": 1`; names of `[a-z][a-z0-9_-]`). Default `{"cpu": 1}`. The demo cluster declares `worker-1` and `worker-2`, which pin a task to one worker. |
| `retries` | Task | No | Per-class budgets: `task`, `worker`, `network` (int 0–10). Defaults: 0, 3, 4. |
| `inputs` | Task | No | In the job file: list of relative paths, read from the job file's folder. `submit` uploads each one and sends the gateway a map `relative_path` → `sha256:<hex>`, which is what the HTTP API accepts (D11.1). |
| `outputs` | Task | No | List of relative paths produced inside workspace. They become the task's artifacts, and the inputs of the tasks that need it. |
| `cache` | Task | No | `false` to disable caching for this task (Phase 7). Default `true`. |

**Path Rules:** Relative, canonical (no `..`, no `\\`, no duplicate slashes), ≤255 chars.

**Rejection:** an invalid job is refused whole with `400` and every error found, not only the first. A job that no live node can run (for example, a capability nobody declares) or whose inputs were never uploaded is refused the same way, before anything starts. So is a job that would fail on the worker as if the worker had failed: a NUL character in an argument, an environment value or a path, or a path that would have to sit inside another (inputs `a` and `a/b`, or a dependency's output `x` and an input `x/y`) (D18.9). A program the job names that cannot run is the task's failure: exit code `127` when it is not found, `126` when it cannot be executed.

## 4.4 CLI Commands

The gateway address is a global option and goes **before** the command: `python3 -m dpes.cli --url <gateway_url> <command> ...`. Without it the client uses `DPES_URL`, or `http://localhost:8000`.

```bash
# Submit job (uploads inputs, sends spec)
python3 -m dpes.cli submit <job_file>
# → prints job_id

# Get full job status (JSON)
python3 -m dpes.cli status <job_id>

# Wait for job completion (polls every second by default), then print the status
python3 -m dpes.cli wait <job_id> [--interval <sec>]

# Download the artifacts of a task (verifies each digest)
python3 -m dpes.cli artifacts <job_id> <task_name> <destination_folder>

# Task log: the last 1000 lines by default; -n 0 prints all of it
python3 -m dpes.cli logs <job_id> <task_name> [-o <offset>] [-n <lines>]
# ... or follow it live until the attempt ends (Ctrl+C stops following)
python3 -m dpes.cli logs <job_id> <task_name> -f [-o <offset>]

# Cache statistics of a job
python3 -m dpes.cli cache-stats <job_id>
```

### Exit Codes (D15.7)

| Code | Meaning | Applies To | What the Caller Does |
|------|---------|------------|----------------------|
| `0` | Success. For `wait`: the job ended `SUCCEEDED` | All commands | Nothing |
| `1` | The job ended `FAILED`: a task failed | `wait` | Fix the code; retrying does not help |
| `2` | The job ended `ERROR`: the infrastructure failed and the retries ran out | `wait` | Resubmit the job |
| `3` | No answer: gateway unreachable, timeout, or a `5xx` (including a `503` after the client's own retries) | All commands | Try again later |
| `4` | Request refused: a `4xx` other than `404` (invalid job, cycle, resource no node has, reused idempotency key, bad parameters, body too large). An input over 16 MiB, a job over 1 MiB, or an input path that is not relative and inside the job's folder is refused by the client itself, before reading or sending anything | All commands | Fix the request |
| `5` | Not found: `404` (unknown job, task or blob, or a task that has not run yet); for `artifacts`, also a task that did not succeed, whose artifacts do not exist | All commands | Check the id |
| `6` | Local error: job file missing or not valid JSON, unreadable input, destination folder that cannot be written | `submit`, `artifacts` | Fix the local files |
| `7` | Invalid answer: an artifact that does not match its digest, or whose path leaves the destination folder (S3) | `artifacts` | Download again; if it repeats, distrust the store |
| `64` | Usage error: missing or malformed arguments, such as an `--interval` that is not a finite number of seconds from zero (`EX_USAGE`, `sysexits.h`) | All commands | Fix the invocation |
| `130` | Interrupted with `Ctrl+C` (128 + SIGINT) | All commands | — |

**Notes:**
- Codes `0`–`2` only ever describe a job's outcome, so no failure of the client can be read as a task failure or an infrastructure failure, the distinction R6 asks for. Every other failure has its own code, grouped by who has to act.
- A `503` (coordinator unavailable, for example while it restarts) is as ambiguous as no answer, so `submit` retries 3× with the same idempotency key and `wait` keeps polling for up to 60 s (D14.5) before exiting with `3`.
- `logs -f` returns `0` on `Ctrl+C`: stopping a follow is not an error. `-n` cannot be combined with `-f`.
- A failure is reported on stderr in one line starting with `dpes:` (a usage error prints the usage first), not as a Python traceback.

### Environment Variables

| Variable | Default | Where | Purpose |
|----------|---------|-------|---------|
| `DPES_URL` | `http://localhost:8000` | Client | Gateway base URL |
| `DPES_LOG_LEVEL` | `INFO` | Every node | Operational log level (`DEBUG`, `INFO`, `WARNING`, `ERROR`) |
| `DPES_FAULT_INJECTION` | (unset) | Workers | `1` enables the injected faults of §4.8; set only in the test cluster |
| `DPES_LOG_MAX_MIB` | `100` | Control node | Ceiling of one attempt's stored log, in MiB (D15.13) |
| `DPES_LOG_CAPTURE_MIB` | `50` | Workers | Output an attempt may write before its command is killed, in MiB (D15.13) |
| `DPES_PLATFORM_ID` | `linux/amd64:gcc` | Control node | Platform part of the cache key: change it when the image's toolchain changes (D16.1) |

### Build Arguments

| Argument | Default | Purpose |
|----------|---------|---------|
| `PIP_DEFAULT_TIMEOUT` | `300` | Seconds pip waits without data before giving up a download (D18.1) |
| `PIP_RETRIES` | `10` | Times pip retries a connection that fails before answering (D18.1) |

They apply only while building, for example `docker compose -f docker/compose.yaml build --build-arg PIP_DEFAULT_TIMEOUT=600`, and the image keeps none of them.

## 4.5 HTTP API (Gateway)

Base URL: `http://127.0.0.1:8000` (only published port)

| Verb & Path | Purpose | Success | Errors |
|-------------|---------|---------|--------|
| `POST /jobs` | Submit job (body ≤ 1 MiB) | `201 {job_id}` | `400 {errors[]}`, `411`, `413`, `503` |
| `GET /jobs/{id}` | Job + task status | `200 {view}` | `404`, `503` |
| `PUT /blobs/{digest}` | Upload blob (≤ 16 MiB) | `201 {digest}` | `400`, `411`, `413`, `503` |
| `GET /blobs/{digest}` | Download blob | `200 application/octet-stream` | `404`, `503` |
| `GET /jobs/{id}/tasks/{task}/logs` | Log of the task's current attempt | `200 text/plain`, or `206` for a byte range | `400`, `404`, `416`, `503` |
| `GET /jobs/{id}/events` | Job event history | `200 [{event}]` | `404`, `503` |

**Idempotent Submission:** Include header `Idempotency-Key: <1-64 [A-Za-z0-9_-]>`. Same key + same job → same `job_id`. Same key + different job → `400`. Client auto-generates key and retries 3× on no answer.

**Size Limits:** the gateway checks `Content-Length` and refuses an oversized body with `413` without reading it, closing the connection; a client still sending would see the connection cut rather than the answer. The CLI therefore checks both limits before sending and exits `4` with the size and the limit (D18.8).

**Blob Integrity:** the gateway refuses a `PUT` whose content does not match its digest (`400`); the store checks again on save, the executor on placement, and the client on every download (S3).

**Task Logs:** the query takes `offset` (first byte, default 0) and `limit` (bytes); `follow=1` keeps the response open (chunked) and streams the log as it grows, until the attempt closes it or nothing new arrives for 5 minutes. A `Range: bytes=N-M` header is the standard alternative to `offset`/`limit` and answers `206` with `Content-Range`, or `416` past the end; mixing both forms is a `400`. A task served from the cache returns the log of the execution it reused (D16.6); a task that has not run yet returns `404`.

**Events:** each event carries `timestamp` (ISO 8601), `type`, `job_id`, `task`, `execution_id` and a `payload`. Types: `TASK_LAUNCHED`, `ATTEMPT_SUCCEEDED`, `ATTEMPT_FAILED`, `RETRY_SCHEDULED`, `TASK_SKIPPED`, `CACHE_HIT`, `JOB_FINISHED`.

## 4.6 Understanding Job Status

```json
{
  "job_id": "82e288b2343b471385d3efa9bef6430a",
  "state": "SUCCEEDED",
  "cache_stats": {"hits": 0, "misses": 4, "bytes_saved": 0},
  "tasks": {
    "compile-main": {
      "state": "SUCCEEDED",
      "needs": [],
      "execution_id": "82e288b2343b471385d3efa9bef6430a/compile-main/0/1",
      "cached": false,
      "cached_from": null,
      "exit_code": 0,
      "timed_out": false,
      "output": "...last 64 KiB of the command's output...",
      "outputs": {"main.o": "sha256:e5e60fe82774..."},
      "failure_class": null,
      "error": null,
      "truncated": false,
      "attempts": [
        {"execution_id": "82e288b2343b471385d3efa9bef6430a/compile-main/0/1",
         "outcome": "SUCCEEDED", "reason": "", "retry_in_s": null}
      ]
    }
  }
}
```

The execution id is `<job>/<task>/<round>/<attempt>`: the round grows only with a `TASK` retry, the attempt with each infrastructure retry. A task served from the cache has `cached: true`, no `execution_id`, and `cached_from` naming the execution whose result it reused. `truncated` says that the settling attempt's log hit its size ceiling.

Each entry of `attempts` ends with one `outcome`: `SUCCEEDED`; `TASK`, `WORKER` or `NETWORK`, the class of a failed attempt, with `retry_in_s` set when a retry was scheduled; or `CACHE_HIT`. The `reason` says why, for example `exit code 3`, `WorkerCrashedError`, `deadline`, or `adopted by reconciliation after WorkerCrashedError` for a lost confirmation.

### Task States

| State | Meaning |
|-------|---------|
| `PENDING` | Waiting for dependencies |
| `RUNNING` | Attempt in flight (may be queued in Ray) |
| `RETRY_WAIT` | Failed with budget left; waiting before retry |
| `SUCCEEDED` | Command exited 0 and produced all its outputs, or the task was served from the cache |
| `FAILED` | Command failed (exit≠0, timeout, missing output); no task retries left |
| `ERROR` | Infrastructure failure (worker/network); no infra retries left |
| `SKIPPED` | Dependency did not succeed |

### Final Job States

| State | Meaning | CLI Exit |
|-------|---------|----------|
| `SUCCEEDED` | All tasks `SUCCEEDED` | 0 |
| `FAILED` | At least one `FAILED` | 1 |
| `ERROR` | No `FAILED`, but at least one `ERROR` | 2 |

## 4.7 Logs & Debugging

### System Operational Logs (Control Node)

```bash
# Full trace of a job (correlated by job_id)
docker logs dpes-head 2>&1 | grep <job_id>

# Single attempt
docker logs dpes-head 2>&1 | grep <job_id>/<task>/<round>/<attempt>
```

Log format (per plan/10):
```
2026-11-15T21:04:05.123Z INFO    coordinator attempt launched execution=a1b2.../compile-main/0/1 resources=cpu:1
2026-11-15T21:04:05.170Z INFO    executor    attempt running execution=a1b2.../compile-main/0/1 host=worker-1 program=gcc args=4
2026-11-15T21:04:05.310Z INFO    executor    command finished execution=a1b2.../compile-main/0/1 exit_code=0 timed_out=False duration_s=0.18
2026-11-15T21:04:05.322Z INFO    executor    result confirmed execution=a1b2.../compile-main/0/1 winner=a1b2.../compile-main/0/1
```
Every line carries `execution=<id>` (contains job/task/round/attempt) or `job=<id>`. Pure modules (`spec`, `dag`, `failures`, `scheduler`, `messages`) never log. Never logs env vars or command output. Executor lines are forwarded by Ray from the workers and may reach the control node's log slightly out of order; sort by the timestamp to read one execution as it happened.

### Task Logs (Phase 4)

```bash
# Live tail, until the attempt ends
python3 -m dpes.cli logs <job_id> <task> -f

# From a byte offset; the last 1000 lines by default, -n 0 for all of them
python3 -m dpes.cli logs <job_id> <task> -o 1000

# Or via HTTP (§4.5)
curl "http://localhost:8000/jobs/<job_id>/tasks/<task>/logs?offset=0"
curl "http://localhost:8000/jobs/<job_id>/tasks/<task>/logs?follow=1"
```

The log is stored on the control node while the command runs, so it outlives the worker that produced it. Two ceilings bound the disk (D15.13): a command that writes more than 50 MiB is killed on the worker and fails as a `TASK` failure with `truncated: true`, and the control node never stores more than 100 MiB for one attempt. When a job ends, the logs of the attempts that did not settle a task are deleted; the settling attempt's log is kept.

### Event History (Phase 4)

```bash
curl http://localhost:8000/jobs/<job_id>/events
```
Returns the job's events oldest first (§4.5): each launch, each attempt's success or failure with its class, each scheduled retry with its wait, skipped tasks, cache hits, and the end of the job with the count of tasks per final state.

## 4.8 Fault Injection (Test Cluster Only)

Enable on workers via compose (`DPES_FAULT_INJECTION=1`). Then in task spec:

```json
{
  "tasks": {
    "flaky": {
      "command": ["make", "test"],
      "env": {"DPES_FAULT": "crash:2"},
      ...
    }
  }
}
```

| Fault Kind | Effect | Coordinator Sees | Class |
|------------|--------|------------------|-------|
| `crash:N` | Executor process exits (first N attempts) | `WorkerCrashedError` | `WORKER`, retried at once |
| `network:N` | Executor returns `INPUT_UNAVAILABLE` (first N) | `ExecutorFailure` | `NETWORK`, retried after a growing wait |
| `hang:N` | Executor sleeps for an hour, longer than any deadline (first N) | Run deadline expiry (`timeout_s` + 5 s) | `NETWORK`, retried after a growing wait |
| `lose-ack:N` | Executor saves the result, then exits without replying (first N) | No reply → reconciliation finds the saved result | None: the result is adopted and the command ran once |

`N` counts attempts within a round. `DPES_FAULT` is part of the task's environment, and therefore of its cache key: once such a task has succeeded, submitting it again is a cache hit and no fault is injected. Set `"cache": false` on the task to repeat an experiment.

## 4.9 Common Issues & Troubleshooting

| Symptom | Likely Cause | Action |
|---------|--------------|--------|
| A command exits `3` with `cannot reach the gateway` | The gateway cannot be reached | `docker compose -f docker/compose.yaml ps`: the head must be `healthy` and port 8000 free on the host; then `docker logs dpes-head` |
| A command exits `3` with `HTTP 503` | The coordinator is unavailable: restarting, or failed to start | Retry after a few seconds; `docker logs dpes-head` shows why |
| `submit` exits `4` | Validation error (cycle, missing input, bad path, unknown field, resource no live node has) | Read every message printed; fix the job file |
| `submit` exits `4` with `over the 16777216-byte limit of a blob` | An input over 16 MiB: blobs travel whole in memory (§6.2) | Keep each input under 16 MiB, for example compressed or split; nothing was sent |
| `submit` exits `6` | The job file or one of its inputs cannot be read, or is not valid JSON | The message names the file; paths in `inputs` are relative to the job file's folder |
| A task stays `RUNNING` | The attempt waits in Ray's queue for free resources | Nothing to do: the queue deadline (1 h) and the run deadline (`timeout_s` + 5 s) end any attempt that never starts or goes silent (D09.4) |
| The image build fails downloading Ray (`ReadTimeoutError`) | A slow or unstable link | Build again; on a very slow link raise `PIP_DEFAULT_TIMEOUT` with `--build-arg` (§4.4) |
| `docker build` rejects `--progress` or other BuildKit options | Docker installed without buildx (e.g., Ubuntu's `docker.io`) | Build through Compose, which carries its own BuildKit: `docker compose -f docker/compose.yaml build` |
| `permission denied` on `/var/run/docker.sock` | The user is not in the `docker` group | `sudo usermod -aG docker $USER`, then log in again (or run `newgrp docker`) |
| After restarting only the head container, tasks never start | Workers do not rejoin a new head by themselves (D14.6) | Restart the whole cluster (`down`, then `up -d`); the journal on `dpes-data` restores every job |
| A resubmitted job finishes without running anything | Not an error: every task was served from the cache | `cache-stats <job_id>`; set `"cache": false` on a task to force it to run |
| `artifacts` exits `7` with `content does not match` | The download was corrupted in transit | Run it again; a file whose digest does not match is never written |
| A downloaded binary does not run | File permissions are not transferred (D11.10) | `chmod +x` it |

## 4.10 Running the Test Suites

```bash
# Unit tests, on the host (on Windows the sandbox and executor tests are skipped)
python3 -m unittest discover -s tests/unit

# With the cluster up, inside the control node: unit tests as root, integration, end-to-end
docker compose -f docker/compose.yaml exec -T head python -W error -m unittest discover -s tests/unit
docker compose -f docker/compose.yaml exec -T head python -m unittest discover -s tests/integration
docker compose -f docker/compose.yaml exec -T head python -m unittest discover -s tests/e2e

# From the host: kills a worker container for real and reads the control node's log
python3 -m unittest discover -s tests/host
```

`scripts/demo.py` runs the end-to-end and host suites after the example job (§4.2). The code is copied into the image, not mounted: after changing it, rebuild with `up -d --build` before running the cluster suites. The host tests need `docker` without `sudo` (§4.1); they restart the worker they kill and wait until Ray sees three nodes again, so they leave the cluster as they found it. On the verification machine each of the first four suites takes about 70 s and the host tests about 30 s.

---

# 5. Delivery and Future Work

## 5.1 Phase 8 — Hardening & Delivery

### 5.1.1 Delivery Items

| Item | Owner | Description | Status |
|------|-------|-------------|--------|
| **F7.7: Coordinator Recovery** | A | Write-ahead journal replayed on restart; in-flight attempts reconciled ([plan/14](../plan/14-fase-8-recuperacion-del-coordinador.md)) | ✅ Done |
| **T5: Architectural Comparison** | B | GitHub Actions, Buildkite, HTCondor and Bazel RBE, with sources ([ARCHITECTURE_COMPARISON.md](ARCHITECTURE_COMPARISON.md)) | ✅ Done |
| **Diagrams Current** | B | 8 `.mmd` + `.svg` pairs regenerated from the current code (plan/05, D05.1) | ✅ Done |
| **Plan Review** | A/B | `plan/00` R1–R9 traceability and risks current | ✅ Done |
| **Linux Verification** | A/B | Every suite and a manual demonstration on an Ubuntu 24.04 workstation, outside CI ([plan/18](../plan/18-fase-8-verificacion-y-entrega.md) §3) | ✅ Done |
| **Slow-Link Build** | A/B | pip timeout and retries as build arguments (D18.1) | ✅ Done |
| **User Guide** | B | Install, submit, query, artifacts, logs, faults, cache, tests: §4 of this report | ✅ Done |
| **T6: Clean Clone Demo** | B | `scripts/demo.py`: build and start the cluster, run the example job and every cut; CI runs it on each push (D18.4) | ✅ Done |
| **T3: Image Publish** | B | The CI job that tested the image pushes it to GHCR: `main` on the main branch, `vX.Y.Z` and `latest` on a version tag (D18.5). The package owner makes it public once | ✅ In CI |
| **Exit Codes** | A/B | Codes 0–2 only describe a job's outcome; every client failure has its own (D18.3) | ✅ Done |
| **README** | A/B | Project summary and quick start: `README.md` in English, `README.es.md` in Spanish, each linked from the other's first line (D18.6) | ✅ Done |
| **Version Tag** | A/B | `v1.0.0`, an annotated tag on the commit that closes Phase 8 and holds the final documentation; its CI run publishes the image (D18.2, D18.7) | ✅ Done |
| **v1.0.1** | A/B | The client checks the size limits before sending: an oversized input or job exits `4` with its size, instead of `3` after a cut connection (D18.8). A job's own fault never counts as the infrastructure's: what cannot reach a process is refused on arrival, and a program that cannot run fails as `TASK` (D18.9). The client never reads a file outside the job's folder, and exits with the code its failure calls for (D18.10) | ✅ Done |

### 5.1.2 Completion Criteria (Cut C8)

1. From **clean clone**, single command starts cluster and runs **all cuts C1–C7** — ✅ met (`scripts/demo.py`, run by CI on every push).
2. **Image published** on GHCR, version tagged in Git — ✅ met (`ghcr.io/sebagonz106/distributed-process-execution-system:main` is public; `v1.0.0` is tagged and published by its CI run).
3. **Coordinator restart** mid-job doesn't prevent completion — ✅ met (`tests/e2e/test_restart.py`).
4. **Architectural comparison** delivered with verified sources — ✅ met.
5. **Diagrams** regenerated and matching implementation — ✅ met.
6. **CI green** on final tag — the tagged code is the code that passed run 46775176933 (the closing commit changes documentation only), and the tag's own run repeats every suite before publishing.
7. **README & user guide** complete — ✅ met (`README.md`, `README.es.md`; user guide in §4).

## 5.2 Future Extensions (Post-Delivery)

The following extensions are **designed, documented, and ready for implementation** but **explicitly outside R1–R9 scope**. They are recorded in `plan/17-futuras-extensiones.md` for post-delivery evaluation.

### E1 — In-Flight Deduplication (F9.6)
- **What:** Detect identical tasks dispatched before any finishes; share a single execution.
- **Value:** Avoids redundant CPU/RAM/network for concurrent identical work (CI/CD matrix jobs); strengthens determinism.
- **Cost:** ~6 person-days; touches `coordinator.py` (in-flight map, journal reconciliation).
- **Dependency:** Phase 8A (coordinator recovery) ✅ complete.
- **Decision:** **Deferred** — not required for R9 (cache base fulfills it); risk of regressing F7.7 with <1 week to delivery.

### E2 — Canonical Cache Index (`cache_entries` table)
- **What:** Dedicated table with one row per action key pointing to the canonical result; enables TTL/eviction without touching `results`.
- **Value:** Operational necessity for bounded store growth; clean anchor for E1 cache-vs-in-flight policy.
- **Cost:** ~2 person-days; `store.py` only (schema, migration, population, eviction).
- **Dependency:** C7 ✅ complete.
- **Decision:** **Deferred** — no eviction policy required by brief (F3.7 priority W); premature without operational pressure.

Both extensions follow the project's decision template (`D17.x`), include pseudocode, test tables, risk matrices, and suggested sprint plans. They are **not commitments** — they exist to make post-delivery work unambiguous if the project continues.

---

# 6. Conclusions and Recommendations

## 6.1 What Works Well

- **Clear track separation (control vs data)** enabled parallel development with minimal conflicts (D04.1).
- **Pure coordinator core (`scheduler.Job`)** makes the hardest logic (DAG, failures, retries, confirmation) testable deterministically in ms without cluster (D02.3).
- **Frozen contracts in `messages.py`** (Phase 1) stabilized integration.
- **Ray failure experiment (Phase 0)** prevented wrong assumptions about what Ray reveals (D06.14).
- **Idempotent save + reconciliation** solves R7 elegantly without distributed locks (D02.10, D12.1–D12.4).
- **Pure classifier** decouples failure taxonomy from Ray, enables exhaustive testing (D09.1).
- **Coordinator write-ahead journal** makes recovery a deterministic replay (D14.1).

## 6.2 Known Limits & Technical Debt

| Limit | Impact | How to Lift |
|-------|--------|-------------|
| Single point of failure (control node) | Availability, not durability | Coordinator replicas with leader election (Raft) + replicated state |
| Incomplete isolation | Task can read worker FS/net, escape via `setsid` | User/process/network namespaces (F3.7) or per-task container (gVisor/Kata) |
| No authentication | Trusted networks only | Mutual TLS + tokens in gateway; `DPES_FAULT_INJECTION` only in test cluster |
| Blobs fully in memory (16 MiB) | Artifact size limit | Chunked upload/download |
| Coordinator journal uncompacted | Linear growth with jobs | Periodic checkpoint of finished jobs |
| No store/cache TTL/GC | Disk grows indefinitely | TTL policy + periodic GC; LRU for cache |
| 3 containers on 1 machine ≠ 3 machines | Fast container death detection ≠ power loss | Multi-machine cluster experiments; document limit (D06.13) |
| Blob/result store actor not restarted (`max_restarts=0`) | If its process dies, transfers fail until the cluster restarts; its state is already on disk | Restart it like the coordinator and the log store (D14.6) |
| Workers do not rejoin a restarted head on their own | Restarting only the control node's container leaves no workers | Restart the whole cluster; the journal restores the jobs (D14.6) |

## 6.3 Recommendations for Continuation

1. **Treat `v1.0.0` as the interface baseline.** The job format, the HTTP API and the exit codes are fixed from here; an incompatible change is a new major version (D18.3, D18.7).
2. **Publish only what CI tested.** New versions are tags on a commit with CI green; the tag's run publishes the image it tested (D18.5).
3. **Keep "no branches, push direct to main" (D04.8).** Review diff locally before push; CI catches regressions.
4. **Document every decision in `plan/` before coding.** The `context → options → decision → why → consequences` format forces thinking and leaves defense trail.

---

# 7. Appendices

## 7.1 Repository Structure (Reference)

```
Distributed-Process-Execution-System/
├── dpes/                    # Main package
│   ├── __init__.py
│   ├── messages.py          # Contracts (frozen Phase 1)
│   ├── spec.py              # Job format & validation
│   ├── dag.py               # Cycle detection
│   ├── failures.py          # Classifier & retry waits
│   ├── scheduler.py         # Pure job state machine
│   ├── hashing.py           # SHA-256, canonical JSON
│   ├── coordinator.py       # Coordinator, blob/result store and log store actors
│   ├── gateway.py           # HTTP API
│   ├── cli.py               # CLI client
│   ├── executor.py          # One attempt (no Ray)
│   ├── sandbox.py           # Command isolation
│   ├── cas.py               # Blobs on disk
│   ├── store.py             # SQLite: results + cache index + journal
│   ├── logstore.py          # Task logs: numbered fragments per attempt
│   └── log.py               # Operational log format
├── tests/
│   ├── unit/                # 425 (367 on Windows)
│   ├── integration/         # 55 with local Ray
│   ├── e2e/                 # 37: cuts C0–C7 + coordinator restart
│   └── host/                # 9 real Docker tests (worker kill, log trace)
├── examples/
│   └── hola/                # Demo: 4 C tasks (compile×2, link, test)
├── docker/
│   ├── Dockerfile           # python:3.12-slim + gcc + make + ray
│   └── compose.yaml         # head (0 CPU) + worker-1,2 (2 CPU each)
├── docs/                    # This report + architectural comparison (English)
├── plan/                    # 19 decision docs (00–18, Spanish)
│   └── diagramas/           # 8 .mmd + .svg pairs
├── experiments/             # Ray failure experiment (Phase 0)
├── scripts/
│   └── demo.py              # Demonstration from a clean clone (T6)
├── .github/workflows/ci.yml # CI: unit + coverage → cluster: unit as root, integration, demo (e2e, host) → publish
├── PROGRESO.md              # Phase board with icons/bars/dates
├── CLAUDE.md                # Project mandatory rules
├── README.md                # Project summary, English
└── README.es.md             # Project summary, Spanish
```

## 7.2 Key Decision References

| Decision | Document | Summary |
|----------|----------|---------|
| D02.1 | plan/02 | Ray as substrate, custom control plane |
| D02.3 | plan/02 | Pure coordinator core in `scheduler.Job` |
| D02.4 | plan/02 | Durable state in SQLite per owner |
| D02.5 | plan/02 | Process workspace isolation |
| D02.7 | plan/02 | Content-addressed store on control node |
| D02.10 | plan/02 | Save before reply, reconcile before retry |
| D09.1 | plan/09 | Pure classifier: evidence → 3 classes |
| D09.4 | plan/09 | Per-attempt queue/run deadlines with start signal |
| D12.1 | plan/12 | SQLite results, first writer wins |
| D14.1 | plan/14 | Coordinator journal = write-ahead log |
| D15.7 | plan/15 | CLI exit codes: 0–2 a job's outcome, one code per kind of failure |
| D15.13 | plan/15 | Log ceilings: capture on the worker, storage on the control node |
| D16.1 | plan/16 | Action key = SHA-256 canonical JSON |
| D16.3 | plan/16 | Cache hit = task SUCCEEDED without attempt |
| D17.1 | plan/17 | In-flight deduplication key = action_key |
| D18.1 | plan/18 | pip timeout and retries as build arguments |
| D18.2 | plan/18 | Delivery order: the version tag last |
| D18.3 | plan/18 | Exit codes that do not overlap job outcomes |
| D18.4 | plan/18 | Clean-clone demonstration as a Python script, run by CI |
| D18.5 | plan/18 | CI publishes the very image it tested |
| D18.6 | plan/18 | README in English, with its Spanish version linked |
| D18.7 | plan/18 | Delivered version: annotated tag `v1.0.0` |
| D18.8 | plan/18 | The client checks the size limits before sending (`v1.0.1`) |
| D18.9 | plan/18 | A job's own fault never counts as the infrastructure's (`v1.0.1`) |
| D18.10 | plan/18 | The client neither reads too much nor exits with a code that is not its own (`v1.0.1`) |

## 7.3 Glossary

| Term | Definition |
|------|------------|
| **Job** | Client submission: map of tasks with dependencies, inputs, outputs, resources |
| **Task** | Unit of work within a job; has command, deps, I/O, resources, retry policy |
| **Attempt** | One execution of a task on a worker; identified by `<job>/<task>/<round>/<attempt>` |
| **Round** | Increments only on intentional `TASK` retry; infra retries share round |
| **Confirmation Point** | Moment executor durably saves result in store *before* replying to coordinator |
| **Reconciliation** | Coordinator queries store for result before retrying on infrastructure failure |
| **Action Key** | SHA-256 of canonical JSON (command, env, inputs path→digest, declared outputs, platform) — cache lookup key |
| **Chained Key** | Action key includes dependency output digests; unchanged artifact doesn't invalidate dependents |
| **Idempotency Key** | Client-provided header on `POST /jobs` to make submission safe to retry |
| **Pure Module** | No Ray, no disk, no clock; testable on Windows without cluster |