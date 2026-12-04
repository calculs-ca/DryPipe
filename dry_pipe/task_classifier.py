import functools
import logging
import os
import re
from pathlib import Path

from dry_pipe import TaskConf
from dry_pipe.core_lib import is_step_banner, read_out_log_last_step, read_drypipe_log_last_step
from dry_pipe.reports import parse_timers_in_log
from dry_pipe.step_metrics import step_records_in_log, is_metrics_line
from dry_pipe.task_process import resolve_inputs_outputs

module_logger = logging.getLogger(__name__)


class TaskClassifier:
    """
    signature(key, state, step, context) reduces a task to a string, tasks with equal signatures have the same
    kind of error, None leaves the task out. context is a TaskClassifyContext.
    The default signature only looks at context.out_log_last_step_extract().
    reads_logs, extract_out_log and extract_drypipe_log decide what status-db reads and stores, see status-db --lean.
    Customize by editing the lists (they are regexes), or by overriding methods in a subclass.
    """

    def __init__(self, error_words=None, stack_frames=None, noise_lines=None, masks=None, max_length=160):

        self.error_words = [
            r"error", r"exception", r"fatal", r"panic", r"traceback",
            r"segmentation fault", r"core dumped", r"abort", r"killed", r"\boom\b", r"out of memory",
            r"not enough", r"insufficient", r"denied", r"not found", r"no such",
            r"cannot", r"can't", r"could not", r"couldn't", r"unable to",
            r"fail", r"cancel", r"exceeded", r"timed? ?out", r"terminate called", r"assert",
            r"no space left", r"non-zero exit", r"exit (status|code) [1-9]", r"execution halted",
            r"invalid", r"illegal", r"unexpected", r"missing", r"corrupt",
        ] if error_words is None else list(error_words)

        self.stack_frames = [
            r"^\s*at\s",                                        # Java, JavaScript
            r"^\s*\.\.\. \d+ more",                             # Java
            r"^\s*File \"",                                     # Python
            r"^\s*[\^~]+\s*$",                                  # Python error markers
            r"^\s*Caused by:\s*$",                              # Java
            r"^\s*\d+:\s+\S",                                   # Rust backtrace, R traceback
            r"^goroutine \d+",                                  # Go
            r"^\s+\S+\.go:\d+",                                 # Go
            r"^#\d+\s+0x",                                      # gdb
        ] if stack_frames is None else list(stack_frames)

        # lines never taken as the error line, besides stack frames
        self.noise_lines = [
            r"^\++ ",                                           # bash xtrace
            r"\b0 (errors?|failures?|failed)\b",
            r"\b(errors?|failures?|failed)\s*[:=]\s*0\b",
            r"\bno errors?\b",
            r"^={16} step \d+ restarted after failure ",        # written to out.log before step_banner existed
        ] if noise_lines is None else list(noise_lines)

        day = r"(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun)[a-z]*"
        month = r"(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*"

        # applied in order, case sensitive
        self.masks = [
            (r"\x1b\[[0-9;?]*[A-Za-z]", ""),                    # ANSI colors and cursor moves
            (r"[\x00-\x08\x0b-\x1f\x7f]", " "),                 # backspaces and other control chars of progress bars
            (rf"\b(?:{day},? )?{month} +\d+,?(?: \d{{4}})? [\d:.]+(?: ?[AP]M)?(?: [A-Z]{{3,4}}\b)?(?: \d{{4}})?", "<date>"),
            (r"\b\d{4}-\d{2}-\d{2}[T ][\d:.,]+(?:Z|[+-]\d{2}:?\d{2})?", "<date>"),
            (r"https?://\S+", "<url>"),
            (r"(?:[A-Za-z]:)?(?:[\w.+\-=@]*[/\\])+[\w.+\-=@]*", "<path>"),
            (r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b", "<uuid>"),
            (r"\b0x[0-9a-fA-F]+\b|\b(?=[0-9a-f]*\d)(?=[0-9a-f]*[a-f])[0-9a-f]{6,}\b", "<hex>"),
            (r"'[^']*'|\"[^\"]*\"|`[^`]*`|‘[^’]*’", "<str>"),
            (r"\d+(\.\d+)?", "<n>"),
            (r"(<\w+>[^\s<]{0,3})(\s*\1)+", r"\1…"),            # collapse repeats: "<n>% <n>% <n>%" -> "<n>%…"
            (r"^\s*<n>%…?\s*", ""),                             # progress output glued at the start of a line
            (r"\s+", " "),
        ] if masks is None else list(masks)

        self.max_length = max_length

    def compile(self):
        self._error_regex = re.compile("|".join(self.error_words), re.IGNORECASE)
        self._stack_frame_regex = re.compile("|".join(self.stack_frames))
        self._noise_regex = re.compile("|".join(self.noise_lines), re.IGNORECASE)
        self._mask_regexes = [(re.compile(regex), replacement) for regex, replacement in self.masks]
        return self

    def is_stack_frame(self, line):
        return self._stack_frame_regex.search(line) is not None

    def is_error_line(self, line):
        return (
            self._error_regex.search(line) is not None
            and not self.is_stack_frame(line)
            and self._noise_regex.search(line) is None
        )

    def mask(self, line, key):
        # a placeholder of word chars, so that a key inside a path gets masked along with the path
        line = line.replace(key, "__task_key__")
        for regex, replacement in self._mask_regexes:
            line = regex.sub(replacement, line)
        return line.replace("__task_key__", "<key>").strip()[:self.max_length]

    def is_meaningful(self, masked_line):
        """has at least one word outside of masks, a bare progress line like '<n>%…' is not meaningful"""
        return re.search(r"(?<!<)\b[A-Za-z]{3,}", masked_line) is not None

    def reads_logs(self, key, state, step, is_lean):
        """False makes the logs of the task missing, for the signature and for status-db"""
        return not (is_lean and state == "completed")

    def extract_out_log(self, context, is_lean):
        """the out.log stored by status-db"""
        return context.out_log_last_step_extract() if is_lean else context.full_out_log()

    def extract_drypipe_log(self, context, is_lean):
        """the drypipe.log stored by status-db"""
        return context.drypipe_log_last_step_extract() if is_lean else context.full_drypipe_log()

    def signature(self, key, state, step, context):

        out_log = context.out_log_last_step_extract()
        if out_log is None:
            return "<no out.log>"

        lines = [l for l in out_log.splitlines() if l.strip() and not is_step_banner(l) and not is_metrics_line(l)]

        error_line = next((l for l in reversed(lines) if self.is_error_line(l)), None)
        if error_line is not None:
            return self.mask(error_line, key)

        return self.no_error_line_signature(lines, key)

    def no_error_line_signature(self, lines, key):

        def top_stack_frame():
            return next((l for l in lines if self.is_stack_frame(l)), None)

        def last_meaningful_line():
            masked_lines = (self.mask(l, key) for l in reversed(lines))
            return next((m for m in masked_lines if self.is_meaningful(m)), None)

        frame = top_stack_frame()
        if frame is not None:
            return "<no error line> frame: " + self.mask(frame, key)

        last = last_meaningful_line()
        if last is not None:
            return "<no error line> last: " + last

        return "<no error line>"


class TaskClassifyContext:
    """
    what a classifier knows of a task besides its key, state and step, read at first use.
    inputs, outputs: see lazy_task_inputs_outputs, runtime_metrics: see RuntimeMetrics.
    A missing log is None, logs not read (status-db --lean on completed tasks) are missing.
    """

    def __init__(self, control_dir, logs_readable=True):
        self.out_log_file = Path(control_dir, "out.log")
        self.drypipe_log_file = Path(control_dir, "drypipe.log")
        self._logs_readable = logs_readable
        self.inputs, self.outputs = lazy_task_inputs_outputs(str(control_dir))
        self.runtime_metrics = RuntimeMetrics(self.drypipe_log_file)

    def has_out_log(self):
        return self._logs_readable and self.out_log_file.exists()

    def has_drypipe_log(self):
        return self._logs_readable and self.drypipe_log_file.exists()

    def out_log_last_step_extract(self):
        """the out.log lines of the last step, at most 1000"""
        return read_out_log_last_step(self.out_log_file, 1000).decode(errors="replace") if self.has_out_log() else None

    def drypipe_log_last_step_extract(self):
        """the drypipe.log lines of the last step, at most 100"""
        return read_drypipe_log_last_step(self.drypipe_log_file, 100).decode(errors="replace") if self.has_drypipe_log() else None

    def full_out_log(self):
        return self.out_log_file.read_bytes().decode(errors="replace") if self.has_out_log() else None

    def full_drypipe_log(self):
        return self.drypipe_log_file.read_bytes().decode(errors="replace") if self.has_drypipe_log() else None


def lazy_task_inputs_outputs(control_dir):
    """
    (task_inputs, task_outputs) of a task, task-conf.json is loaded at the first attribute access of either.
    A file is a Path, a file_set a list of Path, a var its value, None if not produced yet.
    """

    task_key = os.path.basename(control_dir)

    @functools.cache
    def inputs_and_outputs():
        task_conf = TaskConf.from_json_file(control_dir)
        return resolve_inputs_outputs(task_conf, control_dir, False, module_logger)

    def input_value(task_input):
        if task_input.type == "file":
            return Path(task_input.resolved_value)
        if task_input.type == "file_set":
            upstream_control_dir = os.path.join(os.path.dirname(control_dir), task_input.upstream_task_key)
            _, upstream_outputs = lazy_task_inputs_outputs(upstream_control_dir)
            return getattr(upstream_outputs, task_input.name_in_upstream_task)
        return task_input.resolved_value

    def output_value(task_output):
        if task_output.type == "file":
            return Path(os.fspath(task_output))
        if task_output.type == "file_set":
            return list(task_output)
        return task_output._resolved_value

    return (
        LazyAttributes(lambda: inputs_and_outputs()[0], input_value, f"task {task_key} has no input"),
        LazyAttributes(lambda: inputs_and_outputs()[1], output_value, f"task {task_key} has no output")
    )


class LazyAttributes:

    def __init__(self, load_declared_by_name, value_of, missing_message):
        self._load_declared_by_name = load_declared_by_name
        self._value_of = value_of
        self._missing_message = missing_message

    def __getattr__(self, name):
        if name.startswith("_"):
            raise AttributeError(name)
        declared = self._load_declared_by_name().get(name)
        if declared is None:
            raise Exception(f"{self._missing_message} '{name}'")
        return self._value_of(declared)


class RuntimeMetrics:
    """
    read from drypipe.log at the first access, an unavailable metric is None.
    see todo/task-runtime-metrics-recording.md
    """

    def __init__(self, drypipe_log_file):
        self._drypipe_log_file = drypipe_log_file

    @functools.cached_property
    def _metrics_by_step(self):
        if not Path(self._drypipe_log_file).exists():
            return {}
        return {record["step"]: record for record in step_records_in_log(self._drypipe_log_file)}

    def _of_all_steps(self, metric):
        return [metrics[metric] for metrics in self._metrics_by_step.values() if metrics[metric] is not None]

    def _of_last_step(self, metric):
        if not self._metrics_by_step:
            return None
        return self._metrics_by_step[max(self._metrics_by_step)].get(metric)

    @property
    def cpu_time(self):
        cpu_times = self._of_all_steps("cpu_time")
        return sum(cpu_times) if cpu_times else None

    @property
    def max_rss(self):
        return max(self._of_all_steps("max_rss"), default=None)

    @property
    def cpus(self):
        return self._of_last_step("cpus")

    @property
    def exit_code(self):
        return self._of_last_step("exit_code")

    @property
    def hostname(self):
        return self._of_last_step("hostname")

    @functools.cached_property
    def _seconds_by_timer(self):
        if not Path(self._drypipe_log_file).exists():
            return {}
        # a restarted task logs its timers again, the last ones win
        return {label: float(seconds) for label, _, seconds in parse_timers_in_log(self._drypipe_log_file)}

    @property
    def elapsed(self):
        return self._seconds_by_timer.get("TASK")

    @property
    def elapsed_by_step(self):
        by_step = {
            int(label.removeprefix("STEP-")): seconds
            for label, seconds in self._seconds_by_timer.items()
            if label.startswith("STEP-")
        }
        return by_step or None
