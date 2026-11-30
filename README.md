**English** · [Español](README.es.md)

# DPES — Distributed Process Execution System

[![CI](https://github.com/sebagonz106/Distributed-Process-Execution-System/actions/workflows/ci.yml/badge.svg)](https://github.com/sebagonz106/Distributed-Process-Execution-System/actions/workflows/ci.yml)

A distributed executor for build and test jobs. Clients submit jobs as directed
acyclic graphs of tasks, each with its command, inputs, declared outputs and
resource requirements; workers run every attempt in an isolated workspace and
return its status, logs and artifacts. The control plane, that is, task
ordering, failure classification, retries, the lost-confirmation protocol and
the content cache, is implemented explicitly on top of [Ray](https://www.ray.io),
which serves only as the substrate for cluster membership, placement and
transport.

> Final project of the *Distributed Systems* course (Computer Science, fourth
> year), Faculty of Mathematics and Computer Science (MATCOM), University of
> Havana, 2026. Project P17: *Distributed build and test executor*.

## Contents

- [Motivation](#motivation)
- [Requirements and how they are met](#requirements-and-how-they-are-met)
- [Failure model and guarantees](#failure-model-and-guarantees)
- [Architecture](#architecture)
- [Getting started](#getting-started)
- [Testing](#testing)
- [Documentation](#documentation)
- [Known limitations](#known-limitations)
- [Authors](#authors)
- [License](#license)

## Motivation

Continuous integration systems turn a code revision and a workflow into many
executable tasks. Such a system has to model dependencies, isolation, logs,
artifacts and caching, and, above all, tell apart a failure of the task (the
code is wrong) from a failure of the infrastructure (a worker died, the network
failed). DPES makes that distinction explicit and testable: every retry, every
classification and every confirmation point is the project's own code, not
behaviour inherited from the middleware. Ray runs each attempt as a task with
its retries disabled, so no failure is masked before the coordinator sees it.

## Requirements and how they are met

| | Requirement | Mechanism | Evidence |
|---|---|---|---|
| R1 | Job reception with dependencies | Validation at the gateway, the trust boundary; atomic rejection listing every error; idempotent submission (`Idempotency-Key`) | Cut C2 |
| R2 | Planning of a DAG of tasks | Cycle detection naming the cycle; ready-set dispatch; resource-aware placement; dependents of a failed task skipped | Cut C2 |
| R3 | Isolated execution on workers | Fresh workspace per attempt, clean environment, unprivileged user, own process group killed on timeout | Cuts C1, C3 |
| R4 | Transfer of inputs and artifacts | Content-addressed store (SHA-256), digest checked at every hop, outputs flowing to dependent tasks | Cut C3 |
| R5 | Recording and streaming of logs | Numbered fragments stored while the command runs; reads by offset and live follow; logs outlive their worker | Cut C4 |
| R6 | Classification of task, worker and network failures | Pure classifier from observed evidence to `TASK`, `WORKER` or `NETWORK`; per-attempt deadlines expose silent workers | Cut C5 |
| R7 | The task finished but its confirmation was lost | Result saved before the reply (confirmation point), first writer wins, reconciliation before any retry; the coordinator replays its journal after a restart | Cuts C6, C8 |
| R8 | Retry policies by failure type | `TASK`: none by default; `WORKER`: immediate; `NETWORK`: exponential backoff with jitter; budgets per task | Cut C5 |
| R9 | Content-based cache | Action key: SHA-256 of command, environment, input digests, declared outputs and platform, chained through the outputs of dependencies | Cut C7 |

Each cut is an end-to-end test in [`tests/e2e`](tests/e2e) that runs against
the real cluster on every push.

## Failure model and guarantees

Workers may crash and never return with their state; the network may lose or
delay messages and partition the control node from a worker; the control node
may crash and recover with what it stored on disk; a client may retry a request
without knowing whether the previous one arrived. Malicious participants and
the loss or silent corruption of the control node's disk are outside the model.
Under these assumptions the system guarantees:

| | Property |
|---|---|
| S1 | A task has at most one confirmed result per round |
| S2 | A task never starts before all its dependencies have succeeded |
| S3 | Delivered content always matches its SHA-256 digest |
| S4 | A cached result is reused only for an identical action key |
| L1 | Every accepted job reaches a final state, provided the control node eventually runs |

The *command* of a task runs at least once; its *result* is confirmed at most
once, and the client observes a single result. Side effects outside the
workspace may repeat; a task that cannot tolerate that sets its infrastructure
retries to zero and obtains at-most-once execution.

## Architecture

```mermaid
flowchart LR
  CLI["Client CLI"]
  subgraph CTRL["Control node"]
    GW["HTTP gateway"]
    CO["Coordinator<br/>(pure state machine)"]
    ST["Blob & result store"]
    LS["Log store"]
    VOL[("Volume dpes-data")]
  end
  subgraph WK["Worker nodes"]
    EX["Attempt: executor + sandbox"]
  end
  CLI -- "HTTP + JSON" --> GW
  GW --> CO
  CO -- "launch attempt<br/>(Ray task, no retries)" --> EX
  EX -- "inputs, outputs,<br/>confirmed result" --> ST
  EX -- "log fragments" --> LS
  ST --- VOL
  LS --- VOL
  CO --- VOL
```

The coordinator's core, `scheduler.Job`, is a pure state machine: it takes
events and returns orders, with no Ray, clock or disk, so the hardest logic is
tested deterministically in milliseconds. A Ray actor wraps it, writes every
call to a SQLite journal before making it, and replays that journal after a
restart. The comparison with GitHub Actions, Buildkite, HTCondor and Bazel
Remote Execution is in
[docs/ARCHITECTURE_COMPARISON.md](docs/ARCHITECTURE_COMPARISON.md).

## Getting started

**Prerequisites:** Docker Engine 29 or newer with Compose v2 (Docker Desktop on
Windows and macOS), Python 3.12 or newer for the client, which uses only the
standard library, and Git. On Linux, calling `docker` without `sudo` requires
membership in the `docker` group.

### One-command demonstration

```bash
git clone https://github.com/sebagonz106/Distributed-Process-Execution-System
cd Distributed-Process-Execution-System
python3 scripts/demo.py
```

The script builds the image, starts a cluster of one control node and two
workers, runs the example job (two compilations in parallel, a link step and a
test), downloads the resulting binary, resubmits the job to show that the cache
serves every task, and finally runs every functional cut. It leaves the cluster
running. On Windows, use `py` instead of `python3`.

### Step by step

```bash
docker compose -f docker/compose.yaml up -d --build --wait

python3 -m dpes.cli submit examples/hola/job.json    # prints the job id
python3 -m dpes.cli wait <job_id>                    # 0 SUCCEEDED, 1 FAILED, 2 ERROR
python3 -m dpes.cli artifacts <job_id> link out/     # verifies every digest
python3 -m dpes.cli logs <job_id> test               # add -f to follow it live

docker compose -f docker/compose.yaml down
```

A job is a JSON document; this is part of the example:

```json
{
  "tasks": {
    "compile-main": {
      "command": ["gcc", "-c", "main.c", "-o", "main.o"],
      "inputs": ["main.c", "greet.h"],
      "outputs": ["main.o"]
    },
    "link": {
      "command": ["gcc", "main.o", "greet.o", "-o", "hola"],
      "needs": ["compile-main", "compile-greet"],
      "outputs": ["hola"]
    }
  }
}
```

### Using the published image

CI publishes to the GitHub Container Registry the image that passed every
suite: `main` follows the main branch, and each version tag is published with
`latest`. To start the cluster without building:

```bash
docker pull ghcr.io/sebagonz106/distributed-process-execution-system:latest
docker tag ghcr.io/sebagonz106/distributed-process-execution-system:latest dpes:dev
docker compose -f docker/compose.yaml up -d --wait
```

The [user manual](docs/TECHNICAL_REPORT.md#4-user-manual) covers the job
format, every command and exit code, the HTTP API, logs, fault injection and
troubleshooting.

## Testing

| Level | Tests | What it covers | Where it runs |
|---|---:|---|---|
| Unit | 412 | Pure modules, gateway, client, stores, sandbox and executor | Host, and as root in the container |
| Integration | 55 | Coordinator and stores on a local Ray with a stand-in executor | Control node |
| End-to-end | 37 | Functional cuts C0 to C7 and the coordinator restart, with injected faults | Control node, against the cluster |
| Host | 9 | A worker container killed for real; a job traced through the logs | Host, with the Docker CLI |

```bash
python3 -m unittest discover -s tests/unit
docker compose -f docker/compose.yaml exec -T head python -m unittest discover -s tests/integration
python3 scripts/demo.py    # example job, end-to-end cuts and host tests
```

GitHub Actions runs every level on each push, the demonstration included, from
a clean checkout.

## Documentation

| Document | Content | Language |
|---|---|---|
| [docs/TECHNICAL_REPORT.md](docs/TECHNICAL_REPORT.md) | Technical report and user manual | English |
| [docs/ARCHITECTURE_COMPARISON.md](docs/ARCHITECTURE_COMPARISON.md) | Comparison with GitHub Actions, Buildkite, HTCondor and Bazel RBE | English |
| [plan/](plan) | Decision log, one document per step: context, options, decision, rationale and consequences | Spanish |
| [PROGRESO.md](PROGRESO.md) | Progress board by phase and requirement | Spanish |

## Known limitations

- The control node is a single point of failure for availability; durability
  rests on SQLite files on a Docker volume.
- Isolation is per process, not per container: a task can read the worker's
  file system and use its network. It is not a security boundary.
- The gateway has no authentication and is published only on `127.0.0.1`.
- Blobs travel whole in memory, up to 16 MiB each.
- The demonstration cluster runs as three containers on one machine, so it
  does not show the timing of real machine failures.

## Authors

- **Juan Carlos Carmenate Díaz** ([@jccarmenate](https://github.com/jccarmenate)): control
  track, that is, job specification, DAG, coordinator, failure classification,
  retries and confirmation.
- **Sebastian González Alfonso** ([@sebagonz106](https://github.com/sebagonz106)):
  data and platform track, that is, image, CI, sandbox, executor, stores, logs
  and cache.

## License

[MIT](LICENSE).
