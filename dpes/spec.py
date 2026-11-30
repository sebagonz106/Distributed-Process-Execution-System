"""Job specification and its validation at the trust boundary.

Pure module. Format and rules: plan/07 (D07.1, D07.2) and plan/08 (D08.1 to
D08.3).
"""

import math
import re
from dataclasses import dataclass, field
from typing import Mapping

from pathlib import PurePosixPath

from dpes.dag import find_cycle
from dpes.failures import DEFAULT_RETRIES
from dpes.hashing import is_digest

DEFAULT_TIMEOUT_S = 600.0
MAX_TIMEOUT_S = 86_400.0

_TASK_NAME = re.compile(r"[A-Za-z0-9_.-]{1,64}")
_ENV_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_CAPABILITY = re.compile(r"[a-z][a-z0-9_-]{0,63}")
_RAY_OWNED = {"memory", "object_store_memory"}  # Ray's own lower-case names
_JOB_FIELDS = {"tasks"}
_TASK_FIELDS = {
    "command", "env", "timeout_s", "needs", "resources", "retries",
    "inputs", "outputs", "cache",
}
MAX_PATH = 255
MAX_RETRIES = 10


class SpecError(ValueError):
    """The job was rejected; `errors` lists every problem found."""

    def __init__(self, errors):
        super().__init__("; ".join(errors))
        self.errors = errors


@dataclass(frozen=True)
class TaskSpec:
    command: tuple[str, ...]
    env: Mapping[str, str]
    timeout_s: float
    needs: tuple[str, ...] = ()
    resources: Mapping[str, float] = field(
        default_factory=lambda: {"cpu": 1.0}
    )
    retries: Mapping[str, int] = field(
        default_factory=lambda: dict(DEFAULT_RETRIES)
    )
    inputs: Mapping[str, str] = field(default_factory=dict)  # path -> digest
    outputs: tuple[str, ...] = ()
    # Whether an identical round that already succeeded may serve this one
    # instead of running it (F9.5, plan/16 D16.4). Tasks whose work must be
    # observed -- a timestamp, a host name, an injected fault -- say no.
    cache: bool = True


@dataclass(frozen=True)
class JobSpec:
    tasks: Mapping[str, TaskSpec]


def parse_job(document, admitting=True) -> JobSpec:
    """Validate a decoded JSON document; raise SpecError listing all errors.

    `admitting` adds the rules on what may enter from now on. The journal
    reads back jobs already accepted without them: a stricter rule must not
    stop the coordinator from replaying them (plan/18, D18.9)."""
    if not isinstance(document, dict):
        raise SpecError(["job: must be a JSON object"])
    errors = [f"{key}: unknown field" for key in document.keys() - _JOB_FIELDS]
    raw_tasks = document.get("tasks")
    if not isinstance(raw_tasks, dict):
        errors.append("tasks: required, an object of named tasks")
        raise SpecError(errors)
    if not raw_tasks:
        errors.append("tasks: a job needs at least one task")

    tasks = {}
    for name, raw in raw_tasks.items():
        if not _TASK_NAME.fullmatch(name):
            errors.append(f"tasks.{name}: invalid name, 1-64 [A-Za-z0-9_.-]")
        task = _parse_task(f"tasks.{name}", raw, errors)
        if task:
            tasks[name] = task

    for name, task in tasks.items():
        for unknown in sorted(set(task.needs) - raw_tasks.keys()):
            errors.append(f"tasks.{name}.needs: unknown task {unknown!r}")
    for name, task in tasks.items():
        errors.extend(_clashes(name, task, tasks))
        if admitting:
            errors.extend(_unrunnable(name, task, tasks))
    cycle = find_cycle({name: task.needs for name, task in tasks.items()})
    if cycle:
        errors.append(f"tasks: dependency cycle {' -> '.join(cycle)}")
    if errors:
        raise SpecError(errors)
    return JobSpec(tasks)


def demand(task: TaskSpec) -> dict[str, float]:
    """What `task` asks of one node, in Ray's resource names (D08.3)."""
    wanted = {}
    for key, amount in task.resources.items():
        if key == "cpu":
            wanted["CPU"] = amount
        elif key == "memory_mb":
            wanted["memory"] = amount * 2**20
        else:
            wanted[key] = amount
    return wanted


def unschedulable(spec: JobSpec, capacities) -> list[str]:
    """Errors for tasks that no single node of `capacities` could ever run.

    `capacities` holds the total resources of each live node, in Ray's names.
    """
    errors = []
    for name, task in spec.tasks.items():
        wanted = demand(task)
        if not any(
            all(node.get(key, 0) >= amount for key, amount in wanted.items())
            for node in capacities
        ):
            errors.append(
                f"tasks.{name}.resources: no live node has "
                f"{dict(task.resources)}"
            )
    return errors


def _parse_task(path, raw, errors):
    if not isinstance(raw, dict):
        errors.append(f"{path}: must be an object")
        return None
    found = len(errors)
    errors.extend(
        f"{path}.{key}: unknown field" for key in raw.keys() - _TASK_FIELDS
    )

    command = raw.get("command")
    if not (
        isinstance(command, list)
        and command
        and all(isinstance(arg, str) for arg in command)
        and command[0]
    ):
        errors.append(f"{path}.command: required, a non-empty list of strings")

    env = raw.get("env", {})
    if not (
        isinstance(env, dict)
        and all(
            _ENV_NAME.fullmatch(key) and isinstance(value, str)
            for key, value in env.items()
        )
    ):
        errors.append(f"{path}.env: must map variable names to strings")

    timeout = raw.get("timeout_s", DEFAULT_TIMEOUT_S)
    if not (_is_amount(timeout) and timeout <= MAX_TIMEOUT_S):
        errors.append(f"{path}.timeout_s: a number in (0, {MAX_TIMEOUT_S:g}]")

    needs = raw.get("needs", [])
    names = isinstance(needs, list) and all(isinstance(n, str) for n in needs)
    if not names:
        errors.append(f"{path}.needs: must be a list of task names")
    elif len(set(needs)) != len(needs):
        errors.append(f"{path}.needs: a task is listed twice")

    resources = _parse_resources(
        f"{path}.resources", raw.get("resources", {}), errors
    )

    retries = raw.get("retries", {})
    if not (
        isinstance(retries, dict)
        and retries.keys() <= DEFAULT_RETRIES.keys()
        and all(
            isinstance(n, int) and not isinstance(n, bool)
            and 0 <= n <= MAX_RETRIES
            for n in retries.values()
        )
    ):
        errors.append(
            f"{path}.retries: whole numbers from 0 to {MAX_RETRIES} for "
            "task, worker and network"
        )

    inputs = raw.get("inputs", {})
    if not (
        isinstance(inputs, dict)
        and all(is_workspace_path(p) and is_digest(d)
                for p, d in inputs.items())
    ):
        errors.append(
            f"{path}.inputs: must map relative paths to sha256 digests"
        )

    outputs = raw.get("outputs", [])
    paths = isinstance(outputs, list) and all(map(is_workspace_path, outputs))
    if not paths:
        errors.append(f"{path}.outputs: must be a list of relative paths")
    elif len(set(outputs)) != len(outputs):
        errors.append(f"{path}.outputs: a path is listed twice")

    cache = raw.get("cache", True)
    if not isinstance(cache, bool):
        errors.append(f"{path}.cache: must be true or false")

    if len(errors) > found:
        return None
    return TaskSpec(
        tuple(command), dict(env), float(timeout), tuple(needs), resources,
        {**DEFAULT_RETRIES, **retries}, dict(inputs), tuple(outputs), cache,
    )


def _parse_resources(path, raw, errors):
    if not isinstance(raw, dict):
        errors.append(f"{path}: must be an object")
        return None
    resources = {"cpu": 1.0}
    for key, amount in raw.items():
        if key == "memory_mb":
            valid = _is_amount(amount) and isinstance(amount, int)
            rule = "a whole number of megabytes above 0"
        elif key == "cpu" or (
            _CAPABILITY.fullmatch(key) and key not in _RAY_OWNED
        ):
            valid = _is_amount(amount)
            rule = "a number above 0"
        else:
            errors.append(
                f"{path}.{key}: invalid capability name, use [a-z][a-z0-9_-]"
                " and not a name Ray uses"
            )
            continue
        if valid:
            resources[key] = amount
        else:
            errors.append(f"{path}.{key}: {rule}")
    return resources


def is_workspace_path(value):
    """Relative, canonical and inside the workspace (plan/11, D11.2)."""
    return (
        isinstance(value, str)
        and 0 < len(value) <= MAX_PATH
        and "\\" not in value
        and PurePosixPath(value).as_posix() == value
        and not PurePosixPath(value).is_absolute()
        and ".." not in PurePosixPath(value).parts
        and value != "."
    )


def _clashes(name, task, tasks):
    """Paths that would reach `name`'s workspace from two sources (D11.3)."""
    source = {path: "its own inputs" for path in task.inputs}
    errors = []
    for need in task.needs:
        for path in tasks[need].outputs if need in tasks else ():
            if path in source:
                errors.append(
                    f"tasks.{name}: {path!r} comes from both "
                    f"{source[path]} and {need!r}"
                )
            source.setdefault(path, repr(need))
    return errors


def _unrunnable(name, task, tasks):
    """What would fail on the worker as if the worker had failed (D18.9)."""
    errors = [
        f"tasks.{name}.{field}: a NUL character cannot reach a process"
        for field, values in (("command", task.command),
                              ("env", task.env.values()),
                              ("inputs", task.inputs),
                              ("outputs", task.outputs))
        if any("\0" in value for value in values)
    ]
    arriving = {path: "its own inputs" for path in task.inputs}
    for need in task.needs:
        for path in tasks[need].outputs if need in tasks else ():
            arriving.setdefault(path, repr(need))
    for inner in sorted(arriving):
        for outer in map(str, PurePosixPath(inner).parents):
            if outer in arriving:  # a file that would have to be a folder
                errors.append(
                    f"tasks.{name}: {inner!r} from {arriving[inner]} would "
                    f"sit inside {outer!r} from {arriving[outer]}"
                )
    return errors


def _is_amount(value):
    # bool is an int in Python: "cpu": true must not mean 1 CPU.
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
        and value > 0
    )
