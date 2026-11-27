# Architecture Comparison: DPES vs. Reference Systems

## 1. Introduction

This document compares the architectural decisions of **DPES (Distributed Process Execution System)** — a final-year Distributed Systems course project (P17, MATCOM, 4th Year) — against four industry reference systems:

| System | Category | Key Reference |
|--------|----------|---------------|
| **GitHub Actions** | Cloud-native CI/CD | [GitHub Actions Docs](https://docs.github.com/en/actions) |
| **Buildkite** | Hybrid CI/CD platform | [Buildkite Docs](https://buildkite.com/docs) |
| **HTCondor** | High-throughput batch scheduler | [HTCondor Manual](https://htcondor.readthedocs.io) |
| **Bazel Remote Execution (RBE)** | Distributed build execution | [Bazel Remote Caching](https://bazel.build/remote/caching), [Remote APIs](https://github.com/bazelbuild/remote-apis) |

DPES is a **purpose-built** system implementing nine functional requirements (R1–R9) derived from a course specification. Its architecture follows a **pure control plane over Ray substrate** design: the coordinator core (`scheduler.Job`, `failures.py`, `scheduler.py`) is a deterministic state machine with no Ray dependencies; Ray provides cluster membership, resource-aware placement, and transport only.

---

## 2. Comparative Analysis

### 2.1 Failure Model

| Dimension | DPES | GitHub Actions | Buildkite | HTCondor | Bazel RBE |
|-----------|------|----------------|-----------|----------|-----------|
| **Classification** | Three explicit classes: `TASK` (command failed), `WORKER` (executor/node died), `NETWORK` (communication/deadline) | Implicit via step conclusions (`success`, `failure`, `cancelled`) + `job.status` | Explicit via `exit_status`, `signal`, `signal_reason` conditions on retry rules | Exit code based (`0` = success, non-zero = failure) with PRE/POST scripts | gRPC status codes; `RetryInfo` for client-side retries |
| **Evidence Source** | Pure classifier from Ray exceptions + executor reports | Step outcomes (`steps.<id>.conclusion`), job status | Agent reports (`exit_status`, `signal`, `signal_reason`) | Job exit code, PRE/POST script exit codes | gRPC status, `RetryInfo` error detail |
| **Granularity** | Per-attempt, per-class budgets | Per-step, per-job | Per-step with conditional rules | Per-job, per-node (with tolerance) | Per-action (action cache key) |
| **Decision Impact** | `TASK` = no retry by default; `WORKER`/`NETWORK` = retry with budget | `if: ${{ failure() }}` conditionals; manual re-run | Automatic retry by `exit_status`/`signal`/`signal_reason`; manual retry button | `max_retries` in submit file; DAGMan `RETRY` per node | Client respects `RetryInfo`; server may execute multiple times |

**Key Difference**: DPES makes the taxonomy **explicit and first-class** in the coordinator logic (pure function `classify : Evidence → {TASK, WORKER, NETWORK}`), while the other systems encode it implicitly in retry configuration or step outcomes.

---

### 2.2 Isolation

| Dimension | DPES | GitHub Actions | Buildkite | HTCondor | Bazel RBE |
|-----------|------|----------------|-----------|----------|-----------|
| **Mechanism** | Fresh temp directory, clean env (`PATH`, `LANG`, `HOME`, declared vars), own process group (SIGKILL on timeout), stdin=/dev/null, unprivileged user `100000+pid` per attempt | Fresh VM per job (hosted runners); self-hosted runners configurable | Whatever agent operator configures; typically container or VM | Working directory per job; optional container via Docker universe | `linux-sandbox` (local); remote workers implement own isolation |
| **Boundary** | Process workspace; declared-only I/O crosses boundary | VM/container boundary | Agent-defined | Working dir; optional container | Sandbox (local); remote worker sandbox |
| **Network** | Task can access network (no namespace isolation yet) | Full network access in VM | Agent-defined | Configurable | Configurable per worker |
| **User** | Unprivileged `100000+pid` per attempt | `runner` user in VM | Agent user | Submitter UID | Worker-defined |

**Key Difference**: DPES uses **process-level isolation with standard library only** (no container-per-task), trading stronger isolation for simplicity and Ray compatibility. GitHub Actions and Buildkite delegate isolation to VM/container layer. HTCondor relies on working directory + optional container. Bazel RBE delegates to remote worker sandbox.

---

### 2.3 Logs

| Dimension | DPES | GitHub Actions | Buildkite | HTCondor | Bazel RBE |
|-----------|------|----------------|-----------|----------|-----------|
| **Capture** | Stdout/stderr to numbered fragments during execution | Live streaming to UI; stored per-step | Live, chunked to Buildkite UI | Files returned at end (or streamed via `tail`) | Remote workers stream stdout/stderr via gRPC |
| **Query** | Offset-based (`GET /logs?offset=N`), live tail (`-f`) | UI scroll, API download | UI, API, CLI `buildkite-agent log` | `condor_tail`, log files | Streamed via gRPC; stored in action cache |
| **Survival** | Fragments on control node volume survive worker death | Stored in GitHub infra | Stored in Buildkite infra | Files on submit node | Stored in action cache (CAS) |
| **Correlation** | Every line carries `execution=<id>` (job/task/round/attempt) or `job=<id>` | Per-step, per-job | Per-step, per-job | Per-job log files | Per-action (in action cache metadata) |
| **Pure Modules** | Never log (`scheduler`, `failures`, `spec`, `dag`, `messages`) | N/A | N/A | N/A | N/A |

**Key Difference**: DPES implements **numbered fragments with offset-based query + live tail** on the control node, decoupling log storage from worker lifetime. GitHub Actions and Buildkite centralize in their SaaS platforms. HTCondor returns files at end. Bazel RBE streams via gRPC and stores in action cache.

---

### 2.4 Artifacts

| Dimension | DPES | GitHub Actions | Buildkite | HTCondor | Bazel RBE |
|-----------|------|----------------|-----------|----------|-----------|
| **Storage** | Content-addressed SHA-256 store on control node (blobs + SQLite) | Explicit `actions/upload-artifact` / `download-artifact` | Agent publishes to Buildkite artifact store | Input/output file transfer via `transfer_input_files` / `transfer_output_files` | Content-addressable store (CAS) + action cache |
| **Transfer** | Client upload by digest → store → executor fetch → executor upload → client download | Explicit upload/download steps | Agent uploads to Buildkite | `transfer_input_files` / `transfer_output_files` | Client uploads inputs to CAS; outputs uploaded to CAS |
| **Verification** | SHA-256 digest verified at every hop (gateway, store, executor, client) | Opaque; no content verification by platform | Verified by Buildkite | Optional checksum | CAS digest verification at every hop |
| **Inter-task Flow** | Dependency outputs auto-placed as inputs (action key chains digests) | `needs` + `actions/download-artifact` | `depends_on` + artifact passing | DAGMan dependency edges + file transfer | Chained action keys via input root digest |

**Key Difference**: DPES uses **content-addressed store with automatic dependency artifact flow** (chained action keys). GitHub Actions and Buildkite require explicit artifact upload/download steps. HTCondor uses file transfer declarations. Bazel RBE chains via action input root digests in CAS.

---

### 2.5 Caching

| Dimension | DPES | GitHub Actions | Buildkite | HTCondor | Bazel RBE |
|-----------|------|----------------|-----------|----------|-----------|
| **Key** | `action_key` = SHA-256(canonical JSON: command, env, inputs path→digest, declared outputs, platform, version) | User-chosen key (`cache` action) | User mounts/cache directory | Not part of model | `Action` digest = hash(command, input_root_digest, env, platform) |
| **Lookup** | Before dispatch (coordinator queries store) | `actions/cache` step | User-managed | Not applicable | `ActionCache.GetActionResult` before `Execute` |
| **Scope** | Per-action (chained via dependency output digests) | User-scoped key | User-scoped | N/A | Per-action (global action cache) |
| **Opt-out** | `cache: false` per task | Omit `cache` step | Don't mount cache | N/A | `do_not_cache = true` on Action |
| **Hit Behavior** | Task `SUCCEEDED` without attempt; `cached_from` in view; original log served | Restore files from cache | Restore from mounted directory | N/A | Download outputs from CAS; mark as `remote cache hit` |
| **Eviction** | None (priority W) | TTL/Size policies | User-managed | N/A | Implementation-specific |

**Key Difference**: DPES implements **automatic content-based caching with chained keys** (dependency output digests flow into dependent's action key). GitHub Actions and Buildkite require user-defined keys. Bazel RBE is the closest: automatic action-key caching via content-addressable CAS + action cache, with `do_not_cache` / `skip_cache_lookup` flags.

---

### 2.6 Retries

| Dimension | DPES | GitHub Actions | Buildkite | HTCondor | Bazel RBE |
|-----------|------|----------------|-----------|----------|-----------|
| **Policy** | Per-class per-task budgets: `TASK:0`, `WORKER:3` immediate, `NETWORK:4` exp-backoff-half-jitter | Manual re-run; `continue-on-error` per step; no automatic retry | Automatic (`retry.automatic` by `exit_status`/`signal`/`signal_reason`, limit default 2); manual button | `max_retries` in submit file (per-job); DAGMan `RETRY` per node (whole node) | Client respects `RetryInfo`; server MAY execute multiple times |
| **Backoff** | Exponential "by half": wait ∈ [cap/2, cap], cap = min(30, 1·2ⁿ) | N/A (manual) | Exponential via multiple rules | N/A (fixed retry) | Server provides `RetryInfo` duration |
| **Budget** | Per-task, per-class configurable | N/A | Per-step rules with limits | Per-job (`max_retries`); per-node (`RETRY`) | Server-controlled via `RetryInfo` |
| **Reconciliation** | Always query store before retry on infra failure | N/A (re-run whole job) | N/A | `max_retries` restarts from scratch | Server MAY execute multiple times |
| **Idempotency** | `Idempotency-Key` on `POST /jobs`; first-writer-wins in store | Re-run with same `GITHUB_SHA`/`GITHUB_REF` | Retries preserve original scheduling timestamp | Rescue DAG preserves completed nodes | Action cache keyed by action digest |

**Key Difference**: DPES implements **per-class budgets with exponential backoff "by half"** and **mandatory reconciliation before retry** (query store first). Buildkite offers flexible rule-based automatic retries. HTCondor uses simple `max_retries` or DAGMan node retries. Bazel RBE delegates to server via `RetryInfo`. GitHub Actions relies on manual re-run.

---

## 3. Architectural Summary

| Aspect | DPES | GitHub Actions | Buildkite | HTCondor | Bazel RBE |
|--------|------|----------------|-----------|----------|-----------|
| **Control Plane** | Pure state machine (`scheduler.Job`) + Ray actor wrapper | SaaS (GitHub infra) | SaaS (Buildkite infra) + agent | `condor_dagman` + `condor_schedd` | Client SDK + remote services |
| **Substrate** | Ray (cluster, placement, transport) | GitHub-hosted runners / self-hosted | Agent on any infra | HTCondor pool | gRPC/HTTP + CAS |
| **State Durability** | SQLite on control node volume (results, journal) | GitHub infra | Buildkite infra | `condor_schedd` queue + history | CAS + action cache (server) |
| **Extensibility** | Pure modules swappable | Actions marketplace | Pipeline YAML + hooks | Submit file + DAG description | gRPC services |
| **Failure Visibility** | Explicit classification + attempt history | Step conclusions + job status | Retry reports + step logs | Node success/failure tables | `RetryInfo` + action cache metadata |

---

## 4. DPES Positioning

DPES occupies a **unique point** in the design space:

| Property | DPES Choice | Rationale |
|----------|-------------|-----------|
| **Control plane purity** | Pure deterministic state machine (`scheduler.Job`) | Testable without cluster; properties S1–S4 verifiable in unit tests |
| **Ray role** | Substrate only (cluster, placement, transport) | Avoids hidden retries/recomputation; explicit failure model |
| **Failure taxonomy** | Three explicit classes (`TASK`/`WORKER`/`NETWORK`) | Course requirement: distinguish task vs infra failure |
| **Confirmation** | Save-before-reply + first-writer-wins + reconciliation | Solves R7 without distributed locks |
| **Caching** | Automatic content-keyed + chained keys | Avoids user-managed keys; correct by construction |
| **Isolation** | Process workspace (stdlib only) | Simplicity; Ray compatibility; no Docker socket in worker |
| **Logs** | Numbered fragments + offset query + live tail | Survives worker death; control-node persistence |

---

## 5. Conclusions

DPES demonstrates that a **pure control plane over a commodity substrate (Ray)** can implement a complete CI/CD execution engine with:

1. **Explicit failure modeling** — three-class taxonomy with evidence-based classification, per-class budgets, and reconciliation.
2. **Content-addressed everything** — artifacts, cache keys, and dependency chains all derive from SHA-256 digests.
3. **Deterministic replay** — coordinator journal + pure state machine enables exact recovery after restart.
4. **Automatic chained caching** — dependency output digests flow into action keys, making cache invalidation correct by construction.
5. **Minimal substrate assumptions** — Ray provides only cluster membership, placement, and transport; all policy is in pure Python.

Compared to the reference systems, DPES trades **operational maturity** (no SaaS, no multi-tenancy, no auth) for **architectural clarity** and **demonstrable correctness**.

---

## 6. References

1. **GitHub Actions**: [Workflow syntax](https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-syntax), [Retrying workflows](https://docs.github.com/en/actions/how-tos/manage-workflow-runs/re-run-workflows-and-jobs), [Contexts](https://docs.github.com/en/actions/reference/workflows-and-actions/contexts), [Artifacts](https://docs.github.com/en/actions/how-tos/write-workflows/choose-what-workflows-do/store-data-as-artifacts)
2. **Buildkite**: [Retry](https://buildkite.com/docs/pipelines/configure/retry), [Pipeline steps](https://buildkite.com/docs/pipelines/configure/defining-steps), [Agent lifecycle](https://buildkite.com/docs/agent/lifecycle), [Promise job failure](https://buildkite.com/docs/pipelines/configure/promise-job-failure), [Dynamic pipelines](https://buildkite.com/docs/pipelines/configure/dynamic-pipelines)
3. **HTCondor**: [DAGMan](https://htcondor.readthedocs.io/en/latest/automated-workflows/dagman-introduction.html), [Node success/failure](https://htcondor.readthedocs.io/en/latest/automated-workflows/dagman-completion.html), [Retry](https://htcondor.readthedocs.io/en/latest/automated-workflows/dagman-reference.html#retry), [Automatic job management](https://htcondor.readthedocs.io/en/latest/users-manual/automatic-job-management.html), [DAGMan config](https://htcondor.readthedocs.io/en/latest/admin-manual/configuration/dagman.html)
4. **Bazel RBE**: [Remote caching](https://bazel.build/remote/caching), [HTTP protocol](https://bazel.build/remote/caching#http-caching-protocol), [Remote APIs](https://github.com/bazelbuild/remote-apis), [Action cache](https://github.com/bazelbuild/remote-apis/blob/main/build/bazel/remote/execution/v2/remote_execution.proto), [CAS](https://bazel.build/remote/caching#content-addressable-storage)
5. **DPES**: [Technical Report](TECHNICAL_REPORT.md), [Plan documents](plan/), [Source code](../dpes/)
