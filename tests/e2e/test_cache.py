"""Cut C7: content cache end-to-end via the real gateway.

Run inside the control node, where the gateway listens (plan/07, D07.18):

    docker compose -f docker/compose.yaml exec -T head \
        python -m unittest discover -s tests/e2e -k cache
"""

import json
import os
import shutil
import tempfile
import unittest

from gateway_client import cli, wait, wait_for_gateway

from dpes.hashing import digest

EXAMPLE = os.path.join(os.path.dirname(__file__), "..", "..", "examples",
                       "hola")


def project_with_cache(tasks=None, unique_suffix=None):
    """A copy of the example with every task CACHEABLE (default)."""
    folder = tempfile.mkdtemp()
    for name in os.listdir(EXAMPLE):
        shutil.copy(os.path.join(EXAMPLE, name), folder)
    if tasks is None:
        with open(os.path.join(folder, "job.json")) as handle:
            tasks = json.load(handle)["tasks"]
    # Explicitly enable cache (it is the default)
    tasks = {name: {**task, "cache": True}
             for name, task in tasks.items()}
    # Add unique env var to make cache key unique across test runs
    if unique_suffix:
        for name, task in tasks.items():
            env = dict(task.get("env", {}))
            env["CACHE_TEST_RUN"] = unique_suffix
            task["env"] = env
    with open(os.path.join(folder, "job.json"), "w") as handle:
        json.dump({"tasks": tasks}, handle)
    return folder


def run_project(folder):
    """Submit job.json from folder, wait for completion, return (code, view)."""
    code, job_id, err = cli("submit", os.path.join(folder, "job.json"))
    if code != 0:
        raise AssertionError(f"the job was rejected: {err}")
    return wait(job_id.strip())


class TestCacheCutC7(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        wait_for_gateway()

    def test_resubmit_unchanged_job_runs_zero_tasks(self):
        """Submit demo job, wait -> SUCCEEDED; resubmit same job.json ->
        wait -> SUCCEEDED, all tasks state=SUCCEEDED, cached=true;
        download artifacts -> digests match first run."""
        import uuid
        unique = uuid.uuid4().hex[:8]
        folder = project_with_cache(unique_suffix=unique)
        self.addCleanup(shutil.rmtree, folder, True)

        # First run: everything executes
        code, view = run_project(folder)
        self.assertEqual(0, code)
        self.assertEqual("SUCCEEDED", view["state"])
        first_outputs = {name: t["outputs"].copy()
                         for name, t in view["tasks"].items()}
        first_cached = {name: t.get("cached", False)
                        for name, t in view["tasks"].items()}

        # All tasks ran, none were cached
        for name, cached in first_cached.items():
            self.assertFalse(cached, f"first run task {name} was cached")

        # Second run: same job.json, same inputs -> cache hit
        code, view = run_project(folder)
        self.assertEqual(0, code)
        self.assertEqual("SUCCEEDED", view["state"])

        # All tasks should be cached
        for name, task in view["tasks"].items():
            self.assertTrue(task.get("cached", False),
                            f"task {name} not cached on resubmit")
            self.assertIsNone(task.get("execution_id"),
                              f"task {name} has execution_id on cache hit")
            self.assertIsNotNone(task.get("cached_from"),
                                 f"task {name} missing cached_from")

        # Artifacts match first run
        for name, task in view["tasks"].items():
            for path, dgst in task["outputs"].items():
                self.assertEqual(first_outputs[name][path], dgst,
                                 f"artifact {name}/{path} digest changed")

    def test_change_source_recompiles_only_affected(self):
        """Submit, then edit one .c file; resubmit -> only that compile +
        dependents run; other compiles show cached=true; final binary
        digest differs."""
        import uuid
        unique = uuid.uuid4().hex[:8]
        # Create a project with two separate source files
        folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, folder, True)

        # Copy example files
        for name in os.listdir(EXAMPLE):
            shutil.copy(os.path.join(EXAMPLE, name), folder)

        # Read original greet.c
        with open(os.path.join(folder, "greet.c"), "r") as f:
            greet_v1 = f.read()

        # First job.json with two compiles
        job_doc = {
            "tasks": {
                "compile-main": {
                    "command": ["gcc", "-c", "main.c", "-o", "main.o"],
                    "inputs": ["main.c", "greet.h"],
                    "outputs": ["main.o"],
                    "cache": True,
                    "env": {"CACHE_TEST_RUN": unique}
                },
                "compile-greet": {
                    "command": ["gcc", "-c", "greet.c", "-o", "greet.o"],
                    "inputs": ["greet.c", "greet.h"],
                    "outputs": ["greet.o"],
                    "cache": True,
                    "env": {"CACHE_TEST_RUN": unique}
                },
                "link": {
                    "command": ["gcc", "main.o", "greet.o", "-o", "hola"],
                    "needs": ["compile-main", "compile-greet"],
                    "outputs": ["hola"],
                    "cache": True,
                    "env": {"CACHE_TEST_RUN": unique}
                },
                "test": {
                    "command": ["sh", "-c", "chmod +x hola && ./hola | grep -x 'hola, mundo'"],
                    "needs": ["link"],
                    "cache": True,
                    "env": {"CACHE_TEST_RUN": unique}
                }
            }
        }
        with open(os.path.join(folder, "job.json"), "w") as f:
            json.dump(job_doc, f)

        # First run
        code, view = run_project(folder)
        self.assertEqual(0, code)
        self.assertEqual("SUCCEEDED", view["state"])
        first_binary = view["tasks"]["link"]["outputs"]["hola"]

        # Modify greet.c (change the greeting string)
        with open(os.path.join(folder, "greet.c"), "w") as f:
            f.write(greet_v1.replace('"hola, %s"', '"hello, %s"'))

        # Second run (same job.json, same unique env -> cache key changes only for modified inputs)
        code, view = run_project(folder)
        # Job should FAIL because test task fails (binary output changed)
        self.assertEqual(1, code)
        self.assertEqual("FAILED", view["state"])

        # compile-main should be cached (main.c unchanged)
        self.assertTrue(view["tasks"]["compile-main"].get("cached", False),
                        "compile-main should be cached")
        # compile-greet should NOT be cached (greet.c changed)
        self.assertFalse(view["tasks"]["compile-greet"].get("cached", True),
                         "compile-greet should run again")
        # link should NOT be cached (its input digest changed)
        self.assertFalse(view["tasks"]["link"].get("cached", True),
                         "link should run again because greet.o changed")
        # test should NOT be cached (link artifact changed)
        self.assertFalse(view["tasks"]["test"].get("cached", True),
                         "test should run again because binary changed")
        # test task should fail (exit code 1 from grep mismatch)
        self.assertEqual("FAILED", view["tasks"]["test"]["state"])
        self.assertEqual(1, view["tasks"]["test"]["exit_code"])

        # Final binary digest differs
        self.assertNotEqual(first_binary, view["tasks"]["link"]["outputs"]["hola"],
                            "final binary digest should differ after source change")

    def test_comment_change_recompiles_but_link_skipped(self):
        """Submit, then add comment to .c (same object digest); resubmit ->
        that compile runs (source changed); link task: cached=true (output
        digest unchanged); final binary digest matches first run."""
        import uuid
        unique = uuid.uuid4().hex[:8]
        folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, folder, True)

        for name in os.listdir(EXAMPLE):
            shutil.copy(os.path.join(EXAMPLE, name), folder)

        with open(os.path.join(folder, "greet.c"), "r") as f:
            greet_v1 = f.read()

        job_doc = {
            "tasks": {
                "compile-main": {
                    "command": ["gcc", "-c", "main.c", "-o", "main.o"],
                    "inputs": ["main.c", "greet.h"],
                    "outputs": ["main.o"],
                    "cache": True,
                    "env": {"CACHE_TEST_RUN": unique}
                },
                "compile-greet": {
                    "command": ["gcc", "-c", "greet.c", "-o", "greet.o"],
                    "inputs": ["greet.c", "greet.h"],
                    "outputs": ["greet.o"],
                    "cache": True,
                    "env": {"CACHE_TEST_RUN": unique}
                },
                "link": {
                    "command": ["gcc", "main.o", "greet.o", "-o", "hola"],
                    "needs": ["compile-main", "compile-greet"],
                    "outputs": ["hola"],
                    "cache": True,
                    "env": {"CACHE_TEST_RUN": unique}
                }
            }
        }
        with open(os.path.join(folder, "job.json"), "w") as f:
            json.dump(job_doc, f)

        # First run
        code, view = run_project(folder)
        self.assertEqual(0, code)
        first_link_digest = view["tasks"]["link"]["outputs"]["hola"]

        # Add a comment to greet.c - this changes the source but NOT the
        # compiled object (gcc ignores comments)
        with open(os.path.join(folder, "greet.c"), "w") as f:
            f.write("/* comment added */\n" + greet_v1)

        # Second run
        code, view = run_project(folder)
        self.assertEqual(0, code)

        # compile-greet runs (source file changed)
        self.assertFalse(view["tasks"]["compile-greet"].get("cached", True),
                         "compile-greet should run after source edit")
        # link is CACHED because greet.o digest is identical
        # NOTE: This test assumes the compiler produces identical output for
        # sources differing only in comments. With gcc this is true.
        self.assertTrue(view["tasks"]["link"].get("cached", False),
                        "link should be cached when greet.o unchanged")
        # Final binary matches
        self.assertEqual(first_link_digest,
                         view["tasks"]["link"]["outputs"]["hola"],
                         "final binary should be identical when object unchanged")


if __name__ == "__main__":
    unittest.main()