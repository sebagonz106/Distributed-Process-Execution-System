"""Demonstration from a clean clone (plan/18, D18.4).

From the root of a fresh clone, with Docker running:

    python3 scripts/demo.py        (on Windows: py scripts/demo.py)

It builds the image and starts the cluster, runs the example job the way the
manual describes, and then every functional cut: the end-to-end tests inside
the control node and the host tests outside it. It stops at the first step
that fails, and leaves the cluster running; stop it with

    docker compose -f docker/compose.yaml down
"""

import json
import os
import platform
import subprocess
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
COMPOSE = ["docker", "compose", "-f", "docker/compose.yaml"]
CLI = [sys.executable, "-m", "dpes.cli"]
JOB = "examples/hola/job.json"
NODES = 3  # the control node and the two workers of docker/compose.yaml
JOIN_S = 120  # how long the workers may take to join the cluster
_LIVE_NODES = ("import ray; ray.init(address='auto', logging_level='ERROR'); "
               "print(sum(node['Alive'] for node in ray.nodes()))")


class Failed(Exception):
    """A step of the demonstration did not succeed."""


def main() -> int:
    try:
        step("Build the image and start the cluster")
        run(*COMPOSE, "up", "-d", "--build", "--wait")
        wait_for_nodes()

        step("Submit the example job and wait for it")
        job_id = run(*CLI, "submit", JOB, capture=True).strip()
        show(json.loads(run(*CLI, "wait", job_id, capture=True)))

        step("Download the binary the job linked, checking its digest")
        with tempfile.TemporaryDirectory() as folder:
            run(*CLI, "artifacts", job_id, "link", folder)
            run_binary(os.path.join(folder, "hola"))

        step("Submit the same job again: the cache serves every task")
        job_id = run(*CLI, "submit", JOB, capture=True).strip()
        view = json.loads(run(*CLI, "wait", job_id, capture=True))
        show(view)
        if not all(task["cached"] for task in view["tasks"].values()):
            raise Failed("the resubmitted job ran a task again")

        step("Functional cuts C0-C7 and the coordinator restart")
        run(*COMPOSE, "exec", "-T", "head",
            "python", "-m", "unittest", "discover", "-s", "tests/e2e")

        step("From the host: a worker killed for real, a job traced in logs")
        run(sys.executable, "-m", "unittest", "discover", "-s", "tests/host")
    except Failed as failure:
        print(f"\ndemo: {failure}", file=sys.stderr)
        return 1
    print("\nDemonstration complete. The cluster is still running; stop it "
          "with:\n    " + " ".join(COMPOSE + ["down"]))
    return 0


def step(title):
    print(f"\n== {title}", flush=True)


def run(*command, capture=False):
    """Run `command` from the repository root; its stdout when captured."""
    shown = ["python" if part == sys.executable else part for part in command]
    print("$ " + " ".join(shown), flush=True)
    try:
        result = subprocess.run(command, cwd=ROOT, text=True,
                                stdout=subprocess.PIPE if capture else None)
    except OSError as error:  # docker not installed, for instance
        raise Failed(f"cannot run {command[0]}: {error}") from None
    if result.returncode != 0:
        raise Failed(f"exit code {result.returncode} from: {' '.join(shown)}")
    return result.stdout


def wait_for_nodes():
    """Until Ray sees every node: `--wait` does not wait for the workers."""
    print(f"waiting until Ray sees {NODES} nodes...", flush=True)
    deadline = time.monotonic() + JOIN_S
    while True:
        result = subprocess.run(
            [*COMPOSE, "exec", "-T", "head", "python", "-c", _LIVE_NODES],
            cwd=ROOT, capture_output=True, text=True)
        counts = [word for word in result.stdout.split() if word.isdigit()]
        if counts and int(counts[-1]) >= NODES:
            return
        if time.monotonic() > deadline:
            raise Failed(f"Ray did not see {NODES} nodes in {JOIN_S} s")
        time.sleep(2)


def show(view):
    for name, task in view["tasks"].items():
        how = ("from the cache" if task["cached"]
               else f"ran as {task['execution_id']}")
        print(f"  {name:14} {task['state']:10} {how}")
    print(f"  job {view['state']}, cache {view['cache_stats']}")


def run_binary(path):
    """Run the binary only where it can run (plan/18, D18.4).

    It is an ELF built by the workers, which on Linux run with the host's own
    architecture; on Windows and macOS they run inside a virtual machine."""
    if platform.system() != "Linux":
        print("  not a Linux host: the job's own `test` task already ran it")
        return
    os.chmod(path, 0o755)  # permissions do not travel with artifacts (D11.10)
    run(path)


if __name__ == "__main__":
    sys.exit(main())
