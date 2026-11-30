"""Command line client of the gateway (plan/07 D07.10; plan/11; plan/15 D15.7).

    python -m dpes.cli submit job.json
    python -m dpes.cli status <job id>
    python -m dpes.cli wait <job id>
    python -m dpes.cli artifacts <job id> <task> <folder>
    python -m dpes.cli logs <job id> <task> [-f] [-o N] [-n N]
    python -m dpes.cli cache-stats <job id>
"""

import argparse
import codecs
import contextlib
import json
import math
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

from dpes.gateway import MAX_BLOB, MAX_BODY
from dpes.hashing import digest
from dpes.spec import is_workspace_path

# 0-2 are only ever a job's outcome; every other failure has its own code, so
# a script never reads a client failure as a task's or the platform's (D15.7).
EXIT_BY_STATE = {"SUCCEEDED": 0, "FAILED": 1, "ERROR": 2}
EXIT_NO_ANSWER = 3  # unreachable, timed out or a 5xx: try again later
EXIT_REFUSED = 4  # a 4xx other than 404: the request has to change
EXIT_NOT_FOUND = 5  # 404: no such job, task, blob, or the task has not run
EXIT_LOCAL = 6  # the job file, an input or the destination folder
EXIT_INVALID_ANSWER = 7  # an artifact that fails its digest or path check
EXIT_USAGE = 64  # EX_USAGE of sysexits.h; argparse's own 2 is ERROR in `wait`
EXIT_INTERRUPTED = 130  # 128 + SIGINT

READ_CHUNK = 8192  # bytes asked of a followed log per read


class RequestFailed(Exception):
    """The gateway answered, and the answer was a failure."""

    def __init__(self, message, status=None):
        super().__init__(message)
        self.status = status  # the HTTP code, when there was one


class NoAnswer(RequestFailed):
    """The request may or may not have taken effect: no answer at all, or a
    503 because the coordinator could not give one (plan/14, D14.5)."""


class GatewayUnreachable(NoAnswer):
    """No answer at all."""


class InvalidAnswer(Exception):
    """The gateway answered with data that fails its verification (S3)."""


class LocalError(Exception):
    """A file on this machine could not be read or written."""


class _Parser(argparse.ArgumentParser):
    """argparse, with usage errors under the client's own code."""

    def error(self, message):
        self.print_usage(sys.stderr)
        self.exit(EXIT_USAGE, f"{self.prog}: error: {message}\n")


SUBMIT_TRIES = 3
UNANSWERED_GRACE_S = 60  # how long `wait` rides out a coordinator's silence
DEFAULT_LINES = 1000  # `logs` prints this many lines from the end (D15.7)


def main(argv=None) -> int:
    parser = _Parser(prog="dpes")
    parser.add_argument(
        "--url", default=os.environ.get("DPES_URL", "http://localhost:8000")
    )
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("submit").add_argument("job_file")
    commands.add_parser("status").add_argument("job_id")
    commands.add_parser("cache-stats").add_argument("job_id")
    wait = commands.add_parser("wait")
    wait.add_argument("job_id")
    wait.add_argument("--interval", type=_seconds, default=1.0)
    artifacts = commands.add_parser("artifacts")
    artifacts.add_argument("job_id")
    artifacts.add_argument("task")
    artifacts.add_argument("folder")
    logs = commands.add_parser("logs")
    logs.add_argument("job_id")
    logs.add_argument("task")
    logs.add_argument("-f", "--follow", action="store_true")
    logs.add_argument("-o", "--offset", type=int, default=0)
    logs.add_argument("-n", "--lines", type=int, default=None,
                      help="lines printed from the end (default 1000; "
                           "0: every one)")
    args = parser.parse_args(argv)
    base = args.url.rstrip("/")
    if args.command == "logs":
        if args.lines is not None and args.follow:
            parser.error("-n: not with -f, which prints every line")
        if args.lines is not None and args.lines < 0:
            parser.error("-n: a whole number from zero")

    try:
        if args.command == "submit":
            print(_submit(base, args.job_file))
            return 0
        if args.command == "logs":
            return _logs(base, args.job_id, args.task, args.follow,
                         args.offset, args.lines)
        job_url = f"{base}/jobs/{urllib.parse.quote(args.job_id, safe='')}"
        # Only `wait` rides out a coordinator that cannot answer (D14.5).
        read = _poll if args.command == "wait" else _call
        view = read(job_url)
        if args.command == "status":
            print(json.dumps(view, indent=2))
            return 0
        if args.command == "cache-stats":
            # What the content cache did for this job (plan/16, D16.8).
            print(json.dumps(view.get("cache_stats", {}), indent=2))
            return 0
        if args.command == "artifacts":
            _download(base, view, args.task, args.folder)
            return 0
        while view["state"] not in EXIT_BY_STATE:
            time.sleep(args.interval)
            view = read(job_url)
        print(json.dumps(view, indent=2))
        return EXIT_BY_STATE[view["state"]]
    except KeyboardInterrupt:
        return EXIT_INTERRUPTED
    except (RequestFailed, InvalidAnswer, LocalError, OSError) as error:
        print(f"dpes: {error}", file=sys.stderr)
        return _failure_code(error)


def _seconds(text):
    """A finite number of seconds from zero, for `--interval` (D18.10)."""
    try:
        value = float(text)
    except ValueError:
        value = math.nan  # refused below, like any other non-time
    if not (math.isfinite(value) and value >= 0):
        raise argparse.ArgumentTypeError(
            f"not a number of seconds from zero: {text!r}")
    return value


@contextlib.contextmanager
def _local(path):
    """Report a failure on a file of this machine as the client's own."""
    try:
        yield
    except OSError as error:
        raise LocalError(f"{path}: {error.strerror or error}") from None


def _submit(base, job_file):
    """Upload each task's listed inputs, then send the job with digests."""
    with _local(job_file), open(job_file, "rb") as handle:
        text = handle.read()
    try:
        document = json.loads(text)
    except ValueError as error:  # not JSON, or not UTF-8
        raise LocalError(f"{job_file}: not valid JSON: {error}") from None
    folder = os.path.dirname(os.path.abspath(job_file))
    # Anything that is not a map of tasks is the gateway's to refuse.
    tasks = document.get("tasks") if isinstance(document, dict) else None
    listed = {
        name: task["inputs"]
        for name, task in (tasks.items() if isinstance(tasks, dict) else ())
        if isinstance(task, dict) and isinstance(task.get("inputs"), list)
    }
    # Each input is a local path and a workspace path at once: one the
    # gateway would refuse is refused before it is read (plan/18, D18.10).
    unfit = [
        f"tasks.{name}.inputs: {path!r} is not a relative path inside the "
        "job's folder"
        for name, paths in listed.items() for path in paths
        if not (is_workspace_path(path) and "\0" not in path)
    ]
    if unfit:
        raise RequestFailed("\n".join(unfit), status=400)
    for name, paths in listed.items():
        tasks[name]["inputs"] = {
            path: _upload(base, os.path.join(folder, path)) for path in paths
        }
    body = json.dumps(document).encode()
    _check_size(job_file, "the job", len(body), MAX_BODY)
    # The same key on every try: if a reply was lost, the gateway answers
    # with the job it already created instead of a second one (D12.7).
    headers = {"Idempotency-Key": uuid.uuid4().hex}
    for tries_left in range(SUBMIT_TRIES - 1, -1, -1):
        try:
            reply = _request(f"{base}/jobs", body, headers=headers)
            return json.loads(reply)["job_id"]
        except NoAnswer:
            if not tries_left:
                raise
            time.sleep(1)


def _upload(base, path):
    with _local(path), open(path, "rb") as handle:
        data = handle.read()
    _check_size(path, "a blob", len(data), MAX_BLOB)
    name = digest(data)
    _request(f"{base}/blobs/{name}", data, method="PUT")
    return name


def _check_size(path, what, size, limit):
    """Refuse what the gateway would refuse (plan/18, D18.8).

    It refuses on Content-Length and closes the connection unread, so a
    client that sent the body would see a cut instead of the 413."""
    if size > limit:
        raise RequestFailed(
            f"{path}: {size} bytes, over the {limit}-byte limit of {what}",
            status=413)


def _download(base, view, task, folder):
    """Fetch every output of `task`, each checked against its digest."""
    if task not in view["tasks"]:
        raise RequestFailed(f"unknown task {task!r}", status=404)
    state = view["tasks"][task]["state"]
    if state != "SUCCEEDED":  # its artifacts do not exist (D18.10)
        raise RequestFailed(f"task {task!r} is {state}: it has no artifacts",
                            status=404)
    outputs = view["tasks"][task]["outputs"]
    for path, name in outputs.items():
        if not is_workspace_path(path):  # never write outside `folder`
            raise InvalidAnswer(f"refusing artifact path {path!r}")
        data = _request(f"{base}/blobs/{name}")
        if digest(data) != name:
            raise InvalidAnswer(f"{path}: content does not match {name}")
        target = os.path.join(folder, path)
        with _local(target):
            os.makedirs(os.path.dirname(target), exist_ok=True)
            with open(target, "wb") as handle:
                handle.write(data)


def _logs(base, job_id, task, follow, offset, lines):
    """Print the task's current attempt from `offset`, whole or as it grows."""
    url = (f"{base}/jobs/{urllib.parse.quote(job_id, safe='')}"
           f"/tasks/{urllib.parse.quote(task, safe='')}/logs")
    if follow:
        _follow(f"{url}?follow=1&offset={offset}")
        return 0
    data = _request(f"{url}?offset={offset}")
    sys.stdout.write(_tail(data, DEFAULT_LINES if lines is None else lines))
    return 0


def _follow(url):
    """Print a log as it comes, until the attempt ends or the user stops it.

    No deadline of our own: a task may be silent for longer than any timeout
    worth guessing, and the gateway ends the stream when the attempt closes
    its log (D15.4). Ctrl+C is the way out, and it is not an error; a gateway
    that does not even accept the connection is left to the system's own
    timeout."""
    decoder = codecs.getincrementaldecoder("utf-8")("replace")
    try:
        with _open(url, timeout=None) as response:
            while True:  # read1: answer as soon as some bytes are there
                piece = response.read1(READ_CHUNK)
                if not piece:
                    break
                sys.stdout.write(decoder.decode(piece))
                sys.stdout.flush()
            sys.stdout.write(decoder.decode(b"", True))  # a cut last character
    except KeyboardInterrupt:
        return


def _tail(data, lines):
    """The last `lines` lines of `data`, or all of it when `lines` is 0.

    Exact, not estimated from a byte count: a guessed offset can start in the
    middle of a line. The whole log is read to do it (plan/15, D15.7)."""
    text = data.decode("utf-8", "replace")
    if lines <= 0:
        return text
    return "".join(text.splitlines(keepends=True)[-lines:])


def _failure_code(error):
    """The exit code of a command that could not finish (D15.7).

    A 5xx says the system could not answer, nothing about the request, so it
    is as much "try again later" as silence is (plan/14, D14.5). An OSError
    that reaches here was raised by the connection: local files are wrapped
    in LocalError where they are opened."""
    if isinstance(error, LocalError):
        return EXIT_LOCAL
    if isinstance(error, InvalidAnswer):
        return EXIT_INVALID_ANSWER
    status = getattr(error, "status", None)
    if status == 404:
        return EXIT_NOT_FOUND
    if status is not None and 400 <= status < 500:
        return EXIT_REFUSED
    return EXIT_NO_ANSWER


def _call(url, body=None):
    return json.loads(_request(url, body))


def _poll(url):
    """`_call`, asking again while there is no answer, for a while."""
    deadline = time.monotonic() + UNANSWERED_GRACE_S
    while True:
        try:
            return _call(url)
        except NoAnswer:
            if time.monotonic() >= deadline:
                raise
            time.sleep(1)


def _request(url, body=None, method=None, headers=None):
    with _open(url, body, method, headers) as response:
        return response.read()


def _open(url, body=None, method=None, headers=None, timeout=30):
    """The open response of a request, with the refusals `_request` raises."""
    request = urllib.request.Request(url, body, headers or {}, method=method)
    try:
        return urllib.request.urlopen(request, timeout=timeout)
    except urllib.error.HTTPError as error:
        with error:
            detail = _detail(error)
        # 503: the coordinator could not answer; the request may have landed.
        failure = NoAnswer if error.code == 503 else RequestFailed
        raise failure(f"HTTP {error.code}: {detail}", error.code) from None
    except urllib.error.URLError as error:
        raise GatewayUnreachable(
            f"cannot reach the gateway at {url}: {error.reason}"
        ) from None


def _detail(response):
    try:
        body = json.load(response)
    except ValueError:
        return "no details"
    return "\n".join(body.get("errors", [])) or body.get("error", "no details")


if __name__ == "__main__":
    sys.exit(main())
