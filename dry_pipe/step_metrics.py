"""
resource usage of steps, written to drypipe.log (and out.log with --metrics-in-out-log):

    #>drypipe:step-metrics step=1 at=... cpu_time=812.3 max_rss=15032385536 cpus=5 exit_code=0 hostname=rc12345
    #>drypipe:step-sample step=1 at=... elapsed=1800 cpu_time=5400.2 mem=... max_rss=... processes=3

step-metrics: once, when the step's process ends, exact, see TaskProcess._wait_for_step_process
step-sample: every --log-metrics-every while the step runs, read from /proc, see StepSampler
step_records_in_log: what the resources command and the status-db table task_step_metrics report
see todo/task-runtime-metrics-recording.md
"""

import os
import re
import threading
import time
from datetime import datetime

DEFAULT_LOG_METRICS_EVERY = "30m"


def parse_duration_seconds(duration):
    """'90s', '30m', '2h' or a number of seconds, 0 disables"""
    m = re.fullmatch(r"\s*(\d+)\s*([smh]?)\s*", str(duration))
    if m is None:
        raise ValueError(f"invalid duration {duration!r}, expected ex: 90s, 30m, 2h")
    count, unit = m.groups()
    return int(count) * {"": 1, "s": 1, "m": 60, "h": 3600}[unit]


def metrics_line(kind, step_number, metrics):
    at = datetime.now().astimezone().isoformat(timespec="seconds")
    pairs = " ".join(f"{name}={value}" for name, value in metrics.items())
    return f"#>drypipe:{kind} step={step_number} at={at} {pairs}"


def is_metrics_line(line):
    return line.startswith("#>drypipe:step-metrics ") or line.startswith("#>drypipe:step-sample ")


STEP_RECORD_FIELDS = [
    "step", "started", "ended", "elapsed", "cpus", "cpu_time", "cpu_eff", "max_rss", "exit_code", "hostname"
]


def step_records_in_log(drypipe_log):
    """
    yields a dict of STEP_RECORD_FIELDS per step of drypipe.log, ordered by step, a value missing from the log is None,
    ex: a step whose job was killed has no end. A step that ran more than once has the values of its last attempt.
    started and ended are the at= of the step-start and step-metrics lines, cpu_eff is cpu_time / (elapsed * cpus).
    Only lines logged by drypipe are read (after the logger's prefix), malformed lines are ignored.
    """

    metric_parsers = {"at": str, "cpu_time": float, "max_rss": int, "cpus": int, "exit_code": int, "hostname": str}

    def info_messages():
        with open(drypipe_log, "r") as log:
            for line in log:
                _, marker, message = line.rstrip("\n").partition(" - INFO - ")
                if marker:
                    yield message

    def key_values(text):
        return dict(pair.split("=", 1) for pair in text.split())

    def step_and_values(message):
        """(step, {field: value}) of a step-start, step-metrics or step timer line, None for other lines"""
        if message.startswith("#>drypipe:step-start "):
            banner = key_values(message.removeprefix("#>drypipe:step-start ").partition(" | ")[0])
            return int(banner["step"]), {"started": banner["at"]}
        if message.startswith("#>drypipe:step-metrics "):
            metrics = key_values(message.removeprefix("#>drypipe:step-metrics "))
            values = {name: parse(metrics[name]) for name, parse in metric_parsers.items() if name in metrics}
            values["ended"] = values.pop("at", None)
            return int(metrics["step"]), values
        if message.startswith("TIME_ELAPSED_FOR:STEP-"):
            step, timer = message.removeprefix("TIME_ELAPSED_FOR:STEP-").split(":", 1)
            return int(step), {"elapsed": float(timer.split(",")[1])}
        return None

    def cpu_eff(record):
        if None in (record["cpu_time"], record["elapsed"], record["cpus"]) or record["elapsed"] * record["cpus"] == 0:
            return None
        return round(record["cpu_time"] / (record["elapsed"] * record["cpus"]), 3)

    records = {}
    for message in info_messages():
        try:
            step_values = step_and_values(message)
        except (ValueError, KeyError, IndexError):
            continue
        if step_values is None:
            continue
        step, values = step_values
        # a step-start begins a new attempt, the values of the previous ones are dropped
        if "started" in values or step not in records:
            records[step] = dict.fromkeys(STEP_RECORD_FIELDS, None) | {"step": step}
        records[step].update(values)

    for step in sorted(records):
        yield records[step] | {"cpu_eff": cpu_eff(records[step])}


def _proc_stats():
    """yields (pid, ppid, cpu seconds of the process and of its waited children) of every visible process"""
    ticks_per_second = os.sysconf("SC_CLK_TCK")
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        try:
            with open(f"/proc/{entry}/stat") as f:
                stat = f.read()
        except OSError:
            # ended since listdir
            continue
        # the command name, in parentheses, can contain spaces and parentheses
        fields = stat[stat.rindex(")") + 2:].split()
        ppid = int(fields[1])
        utime, stime, cutime, cstime = (int(f) for f in fields[11:15])
        yield int(entry), ppid, (utime + stime + cutime + cstime) / ticks_per_second


def _process_tree(root_pid):
    """{pid: cpu seconds} of root_pid and its descendants"""
    stats = list(_proc_stats())
    children_of = {}
    for pid, ppid, _ in stats:
        children_of.setdefault(ppid, []).append(pid)
    cpu_of = {pid: cpu for pid, _, cpu in stats}

    def descendants(pid):
        yield pid
        for child in children_of.get(pid, []):
            yield from descendants(child)

    return {pid: cpu_of[pid] for pid in descendants(root_pid) if pid in cpu_of}


def _memory_of(pid):
    """(proportional set size, peak rss) in bytes, Pss counts shared pages once over the tree, (0, 0) if ended"""

    def kib_value(file, key):
        with open(file) as f:
            for line in f:
                if line.startswith(key):
                    return int(line.split()[1]) * 1024
        return 0

    try:
        return kib_value(f"/proc/{pid}/smaps_rollup", "Pss:"), kib_value(f"/proc/{pid}/status", "VmHWM:")
    except OSError:
        return 0, 0


def sample_process_tree(root_pid):
    tree = _process_tree(root_pid)
    memories = [_memory_of(pid) for pid in tree]
    return {
        "cpu_time": round(sum(tree.values()), 2),
        "mem": sum(pss for pss, _ in memories),
        "max_rss": max((hwm for _, hwm in memories), default=0),
        "processes": len(tree)
    }


class StepSampler:
    """
    logs a step-sample every interval_seconds, from a daemon thread: a /proc read that blocks (a process
    stuck in the kernel) stalls the samples, never the step, nor the signal handlers of the main thread
    """

    def __init__(self, interval_seconds, step_number, pid, log_line, logger):
        self._interval_seconds = interval_seconds
        self._step_number = step_number
        self._pid = pid
        self._log_line = log_line
        self._logger = logger
        self._stopped = threading.Event()

    def __enter__(self):
        try:
            threading.Thread(target=self._sample_until_stopped, daemon=True, name="drypipe-step-sampler").start()
        except Exception as ex:
            # ex: thread limit reached, the step runs without samples
            self._logger.exception(ex)
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self._stopped.set()

    def _sample_until_stopped(self):
        start = time.time()
        while not self._stopped.wait(self._interval_seconds):
            try:
                sample = {"elapsed": round(time.time() - start), **sample_process_tree(self._pid)}
                if not self._stopped.is_set():
                    self._log_line(metrics_line("step-sample", self._step_number, sample))
            except Exception as ex:
                self._logger.exception(ex)
