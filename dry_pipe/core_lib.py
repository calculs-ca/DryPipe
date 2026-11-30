import importlib
import logging
import os
import subprocess
import re
import signal
import sys
import time
import traceback
from contextlib import contextmanager
from datetime import datetime
from logging.handlers import RotatingFileHandler


class CliUserError(Exception):
    """A failure caused by the user's input or environment: the message is enough, no stack trace"""
    explainer = None


@contextmanager
def critical_section(warning):
    """
    CTRL+C inside the block asks whether to kill now, or to wait for the block to complete,
    waiting is the default, and the only choice when there is no terminal to ask
    """
    interrupted = False

    def ask_kill_or_wait(signum, frame):
        nonlocal interrupted
        if sys.stdin.isatty():
            try:
                answer = input(f"\n{warning}\n[w]ait or [k]ill ? (w) ")
            except EOFError:
                answer = ""
            if answer.strip().lower().startswith("k"):
                raise KeyboardInterrupt
        interrupted = True

    previous_handler = signal.signal(signal.SIGINT, ask_kill_or_wait)
    try:
        yield
    finally:
        signal.signal(signal.SIGINT, previous_handler)

    if interrupted:
        raise KeyboardInterrupt


def instance_log_file(pipeline_instance_dir):
    return os.path.join(pipeline_instance_dir, ".drypipe", "instance.log")


def create_instance_logger(pipeline_instance_dir, level=logging.INFO):
    """
    Every pipeline instance has a single instance.log, shared by the daemon (PipelineInstance)
    and by every standalone CLI invocation (sbatch, array-submit, task, etc.) operating on that
    same instance. This returns a logger bound to that file, creating .drypipe/ if needed.
    """
    log_file = instance_log_file(pipeline_instance_dir)

    os.makedirs(os.path.dirname(log_file), exist_ok=True)

    l = logging.getLogger(f"pipeline-instance-logger-{os.path.basename(pipeline_instance_dir)}")
    l.propagate = False
    for h in l.handlers:
        h.close()
    l.handlers.clear()

    file_handler = RotatingFileHandler(
        filename=log_file,
        maxBytes=1024 * 1024 * 10, backupCount=3
    )
    file_handler.setLevel(level)
    file_handler.setFormatter(
        logging.Formatter("%(asctime)s - %(levelname)s - %(message)s", datefmt='%Y-%m-%d %H:%M:%S%z')
    )
    l.addHandler(file_handler)
    l.setLevel(level)

    return l


class RetryableRsyncException(Exception):
    def __init__(self, message):
        super().__init__(message)


class PortablePopen:

    def __init__(self, process_args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=None, shell=False, stdin=None, start_new_session=False):

        if stdout is None:
            raise Exception(f"stdout can't be None")

        if stderr is None:
            raise Exception(f"stderr can't be None")

        if isinstance(process_args, list):
            self.process_args = [str(p) for p in process_args]
        else:
            self.process_args = process_args

        self.popen = subprocess.Popen(
            process_args,
            stdout=stdout,
            stderr=stderr,
            shell=shell,
            env=env,
            stdin=stdin,
            start_new_session=start_new_session
        )

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.popen.__exit__(exc_type, exc_val, exc_tb)

    def wait(self, timeout=None):
        return self.popen.wait(timeout)

    def stderr_as_string(self):
        return self.popen.stderr.read().decode("utf8")

    def stdout_as_string(self):
        return self.popen.stdout.read().decode("utf8")

    def read_stdout_lines(self):
        for line in self.popen.stdout.readlines():
            yield line.decode("utf8")

    def iterate_stdout_lines(self):
        for line in self.popen.stdout:
            yield line.decode("utf8")

    def safe_stderr_as_string(self):
        i = 0
        try:
            s = self.popen.stderr.read()
            i = 1
            return s.decode("utf8")
        except Exception as e:
            return f"failed to capture process stderr ({i}): {e}"

    def communicate(self, timeout=None):
        """
        wait for the process to end, and return its (stdout, stderr) as strings.

        Unlike wait(), it doesn't deadlock when the process writes more than the OS pipe buffer
        (64k on linux) can hold, ex: squeue on a large array, because it reads both pipes while
        waiting, instead of waiting for an end that can't come until the pipes are drained.
        """

        def as_string(b):
            if b is None:
                return ""
            return b.decode("utf8")

        out, err = self.popen.communicate(timeout=timeout)
        return as_string(out), as_string(err)

    def raise_if_non_zero(self):
        r = self.popen.returncode
        if r != 0:
            if isinstance(self.process_args, list):
                msg = " ".join(self.process_args)
            else:
                msg = self.process_args
            raise Exception(
                f"process invocation returned non zero {r}: {msg}\nstderr: {self.safe_stderr_as_string()}"
            )

    def wait_and_raise_if_non_zero(self, timeout=None):
        self.popen.wait(timeout)
        self.raise_if_non_zero()


def assert_slurm_supported_version():

    with PortablePopen(
        ["sbatch", "--version"]
    ) as p:

        p.wait()

        if p.popen.returncode != 0:
            return

        out = p.stdout_as_string()
        version_s = out.split()[1]

        version = version_s.split(".")

        if len(version) != 3:
            raise Exception(f"unrecognized slurm version: {out}")
        else:
            v1, v2, v3 = [int(v0) for v0 in version]
            if v1 < 21:
                raise Exception(f"unsupported sbatch version {version_s}")

        return v1, v2, v3


def is_inside_slurm_job():
    return "SLURM_JOB_ID" in os.environ


class UpstreamTasksNotCompleted(Exception):
    def __init__(self, upstream_task_key, msg):
        self.upstream_task_key = upstream_task_key
        self.msg = msg


class FileCreationDefaultModes:
    pipeline_instance_directories = 0o774
    pipeline_instance_scripts = 0o774

def func_from_mod_func(mod_func):

    mod, func_name = mod_func.split(":")

    if not mod.startswith("."):
        module = importlib.import_module(mod)
    else:
        module = importlib.import_module(mod[1:])

    python_task = getattr(module, func_name, None)
    if python_task is None:
        raise Exception(f"function {func_name} not found in module {mod}")

    return python_task




def invoke_rsync(command):
    def _rsync_error_codes(code):
        """
        Error codes as documented here: https://download.samba.org/pub/rsync/rsync.1
        :param code rsync error code:
        :return (is_retryable, message):
        """
        if code == 1:
            return False, 'Syntax or usage error'
        elif code == 2:
            return False, 'Protocol incompatibility'
        elif code == 3:
            return True, 'Errors selecting input/output'
        elif code == 4:
            return False, 'Requested action not supported'
        elif code == 5:
            return True, 'Error starting client-serve'
        elif code == 6:
            return True, 'Daemon unable to append to log-file'
        elif code == 10:
            return True, 'Error in socket I/O'
        elif code == 11:
            return True, 'Error in file I/O'
        elif code == 12:
            return True, 'Error in rsync protocol data stream'
        elif code == 13:
            return True, 'Errors with program diagnostics'
        elif code == 14:
            return True, 'Error in IPC code'
        elif code == 20:
            return True, 'Received SIGUSR1 or SIGINT'
        elif code == 21:
            return True, 'Some error returned by waitpid()'
        elif code == 22:
            return True, 'Error allocating core memory'
        elif code == 23:
            return True, 'Partial transfer due to error'
        elif code == 24:
            return True, 'Partial transfer due to vanished source file'
        elif code == 25:
            return True, 'The --max-delete limit stopped deletions'
        elif code == 30:
            return True, 'Timeout in data send/received'
        elif code == 35:
            return True, 'Timeout waiting for daemon'
        else:
            return False, f'unknown error: {code}'

    with PortablePopen(command, shell=True) as p:
        p.popen.wait()
        if p.popen.returncode != 0:
            is_retryable, rsync_message = _rsync_error_codes(p.popen.returncode)
            msg = f"rsync failed: {rsync_message}, \n'{command}' \n{p.safe_stderr_as_string()}"
            if not is_retryable:
                raise Exception(msg)
            else:
                raise RetryableRsyncException(msg)


def exec_remote(user_at_host, cmd, logger_func=None):
    p_args = ["ssh", user_at_host, " ".join(cmd)]

    if logger_func is not None:
        logger_func(" ".join(p_args))

    with PortablePopen(p_args) as p:
        p.wait_and_raise_if_non_zero()
        return p.stdout_as_string()


def expandvars_from_dict(data, environ=os.environ):
    out = ""
    regex = r'''
             ( (?:.*?(?<!\\))                   # Match non-variable ending in non-slash
               (?:\\\\)* )                      # Match 0 or even number of backslash
             (?:$|\$ (?: (\w+)|\{(\w+)\} ) )    # Match variable or END
        '''

    for m in re.finditer(regex, data, re.VERBOSE|re.DOTALL):
        this = re.sub(r'\\(.)', lambda x: x.group(1), m.group(1))
        v = m.group(2) if m.group(2) else m.group(3)
        if v and v in environ:
            this += environ[v]
        out += this
    return out


class SleepySpinner:

    def __init__(self, sleep_schedule, logger=None):

        if not isinstance(sleep_schedule, (list, tuple)):
            raise Exception(f"expected list or tuple, got {type(sleep_schedule)}")

        if len(sleep_schedule) == 0:
            raise Exception(f"sleep_schedule is empty")

        self.sleep_schedule = sleep_schedule
        self.idx = 0
        self.logger = logger

    def __enter__(self):
        return self

    def __exit__(self, type, value, traceback):
        return

    def next_sleep(self):
        return self.sleep_schedule[self.idx]

    def sleep(self):

        if self.logger is not None:
            self.logger.debug(f"will sleep {self.sleep_schedule[self.idx]}")

        time.sleep(self.next_sleep())

        if self.idx < len(self.sleep_schedule) - 1:
            self.idx += 1


def format_seconds_to_hhmmss(seconds):
    hours = seconds // (60 * 60)
    seconds %= (60 * 60)
    minutes = seconds // 60
    seconds %= 60
    return "%02i:%02i:%02i" % (hours, minutes, seconds)


class TimeLogger:
    def __init__(self, label, logger_func):
        self.start_time = None
        self.end_time = None
        self.label = label
        self.logger_func = logger_func
        self.has_logged_elapsed = False

    def __enter__(self):
        self.logger_func(f"START_TIMER_FOR:{self.label}")
        self.start_time = time.time()

    def __exit__(self, exc_type, exc_val, exc_tb):
        # a timer logs its elapsed time once: TaskProcess closes its timers from the signal
        # handlers, and a signal can land at any point, including on an already ended timer
        if self.has_logged_elapsed:
            return
        self.has_logged_elapsed = True

        self.end_time = time.time()
        t = self.end_time - self.start_time

        td = format_seconds_to_hhmmss(round(t))

        self.logger_func(f"TIME_ELAPSED_FOR:{self.label}: {td}, {round(t, 2)}")


def reversed_lines(file):
    """lines (bytes) of file, last first, read backwards from the end: the cost is the lines consumed"""
    block_size = 8192
    with open(file, "rb") as f:
        position = f.seek(0, os.SEEK_END)
        # the first line of a block is complete only once the previous block is prepended
        partial_line = b""
        while position > 0:
            read_size = min(block_size, position)
            position -= read_size
            f.seek(position)
            lines = (f.read(read_size) + partial_line).splitlines(keepends=True)
            partial_line = lines.pop(0)
            yield from reversed(lines)
        if partial_line:
            yield partial_line


def step_banner(step_number, job_id, description):
    """written to out.log and drypipe.log when a step starts, see TaskProcess._run_steps"""
    at = datetime.now().astimezone().isoformat(timespec="seconds")
    return f"#>drypipe:step-start step={step_number} job={job_id} at={at} | {description}"


def is_step_banner(line):
    """
    an old step banner is the one written before step_banner existed, it can follow output with no trailing
    newline. The old "step N restarted after failure" line, written in the same style, is not a step banner
    """
    def is_old_step_banner():
        return re.search(r"={16} .+ ={20,}\s*$", line) is not None and \
            re.search(r"={16} step \d+ restarted after failure ", line) is None

    return line.startswith("#>drypipe:step-start ") or is_old_step_banner()


def read_last_step_lines(file, is_step_start, max_line_count):
    """
    bytes of the lines of the last step, starting with its first line. A last step longer than max_line_count
    lines keeps its first line and its last max_line_count lines. Without a step start, the last max_line_count lines.
    """

    def start_and_kept_lines_last_first():
        kept_line_count = 0
        for line in reversed_lines(file):
            if is_step_start(line.decode(errors="replace")):
                yield line
                return
            if kept_line_count < max_line_count:
                kept_line_count += 1
                yield line

    return b"".join(reversed(list(start_and_kept_lines_last_first())))


def read_out_log_last_step(file, max_line_count):
    return read_last_step_lines(file, is_step_banner, max_line_count)


def read_drypipe_log_last_step(file, max_line_count):
    # START_TIMER_FOR is logged by the TimeLogger of each step, before step_banner existed
    return read_last_step_lines(
        file, lambda line: "#>drypipe:step-start " in line or "START_TIMER_FOR:STEP-" in line, max_line_count
    )


def current_stack_as_string():
    stack_trace_list = traceback.format_stack()[:-3]
    return "".join(stack_trace_list)