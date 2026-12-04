import csv
import fnmatch
import json
import logging
import os
import sqlite3
import sys
import time
import traceback
from itertools import groupby
from pathlib import Path

from dry_pipe.core_lib import TimeLogger, current_stack_as_string, create_instance_logger
from dry_pipe.state_file import StateFile
from dry_pipe.step_metrics import step_records_in_log, STEP_RECORD_FIELDS
from dry_pipe.state_machine import StateMachine, AllRunnableTasksCompletedOrInError
from dry_pipe.state_file_tracker import StateFileTracker
from dry_pipe.task_process import TaskProcess

logger = logging.getLogger(__name__)

class PipelineInstance:

    def __init__(self, pipeline, pipeline_instance_dir, logger=None, instance_log_level="INFO"):
        self.pipeline = pipeline
        self.state_file_tracker = StateFileTracker(pipeline_instance_dir)
        if not self.state_file_tracker.instance_exists():
            self.prepare_instance_dir()
        self.monitor = None

        self.for_dry_run = False

        self.catch_exception = True

        if logger is not None:
            self.instance_logger = logger
        else:
            logging_level = logging.DEBUG if instance_log_level == "DEBUG" else logging.INFO

            self.instance_logger = create_instance_logger(pipeline_instance_dir, level=logging_level)

            self.instance_logger.info("log level: %s", logging.getLevelName(logging_level))


    def pipeline_instance_log(self):
        return os.path.join(self.state_file_tracker.pipeline_work_dir, "instance.log")

    def pipeline_instance_dir(self):
        return self.state_file_tracker.pipeline_instance_dir

    def prepare_instance_dir(self):
        self.state_file_tracker.prepare_instance_dir({
            "__generator": self.pipeline.generator_mod_func,
            "__pipeline_code_dir": self.pipeline.pipeline_code_dir,
            "__containers_dir": self.pipeline.containers_dir
        })

    @staticmethod
    def upgrade_drypipe_in(pid):
        pwd = Path(pid).joinpath(".drypipe")
        conf = pwd.joinpath("conf.json")
        mod_func = None
        if conf.exists():
            with open(conf) as json_file:
                conf_json = json.load(json_file)
                mod_func = conf_json.get("mod_func")

        StateFileTracker.copy_drypipe_code(pwd, mod_func)

    def upgrade_drypipe(self):
        PipelineInstance.upgrade_drypipe_in(self.pipeline_instance_dir())

    def reset_state_tracker(self):
        self.state_file_tracker = StateFileTracker(self.state_file_tracker.pipeline_instance_dir)

    def run_sync(self, until_patterns=None, run_tasks_in_process=True, filters=(), sleep_schedule=None):
        self._run(until_patterns, run_tasks_in_process, True, sleep_schedule, filters=filters)

    def run(
        self, until_patterns=None, restart_failed=False, reset_failed=False, sleep_schedule=None,
        log_metrics_every=None, metrics_in_out_log=None
    ):
        self._run(
            until_patterns, False, False,
            sleep_schedule, restart_failed, reset_failed,
            log_metrics_every=log_metrics_every, metrics_in_out_log=metrics_in_out_log
        )

    def _run(
        self, until_patterns, run_tasks_in_process, run_tasks_sync, sleep_schedule,
        restart_failed=False, reset_failed=False, filters=(), log_metrics_every=None, metrics_in_out_log=None
    ):

        if sleep_schedule is None:
            sleep_schedule = [0, 1, 5, 10]

        self.instance_logger.info("sleep schedule: %s", sleep_schedule)

        if until_patterns is not None and not isinstance(until_patterns, list):
            raise Exception(f"invalid type for until_patterns: {type(until_patterns).__name__}, must be List[str]")

        state_machine = StateMachine(
            self.state_file_tracker,
            self.pipeline.task_generator,
            until_patterns=until_patterns,
            instance_logger=self.instance_logger,
            filters=filters
        )

        def iterate_work_rounds(restart_failed, reset_failed):
            try:
                sleep_idx = 0
                max_sleep_idx = len(sleep_schedule) - 1
                while True:
                    c = 0
                    for state_file in state_machine.iterate_tasks_to_launch(
                        monitor=self.monitor, restart_failed=restart_failed, reset_failed=reset_failed
                    ):
                        control_dir = state_file.control_dir()
                        as_subprocess = not run_tasks_in_process
                        wait_for_completion = run_tasks_sync
                        tp = TaskProcess(
                            control_dir, as_subprocess=as_subprocess,
                            wait_for_completion=wait_for_completion, no_logger=as_subprocess,
                            log_metrics_every=log_metrics_every, metrics_in_out_log=metrics_in_out_log
                        )

                        def r():
                            if not self.for_dry_run:
                                with TimeLogger(tp.task_key, self.instance_logger.debug):
                                    tp.run(by_pipeline_runner=True, instance_logger=self.instance_logger)
                            else:
                                self.instance_logger.info(
                                    "dry run, would have launched %s in state %s",
                                    tp.task_key,
                                    state_file
                                )

                        yield r, None
                        c += 1
                        sleep_idx = 0

                    self.instance_logger.debug("DAG round completed")

                    if c == 0:
                        if sleep_idx < max_sleep_idx:
                            sleep_idx += 1
                        yield None, sleep_schedule[sleep_idx]

                    restart_failed = False
                    reset_failed = False

            except AllRunnableTasksCompletedOrInError:
                msg = f"no more tasks to launch"
                logger.info(msg)
                self.instance_logger.info(msg)
                yield None, None

            except Exception as ex:
                self.instance_logger.debug(f"entrypoint of exception %s", current_stack_as_string())
                self.instance_logger.error(f"unexpected error in %s", exc_info=ex)
                if not self.catch_exception:
                    raise ex
                yield None, None

        def mon():
            if self.monitor is not None:
                self.monitor.dump(
                    state_machine.state_file_tracker
                )

        for func, suggested_sleep in iterate_work_rounds(restart_failed, reset_failed):
            if func is not None:
                func()
                mon()
            elif suggested_sleep is not None:
                self.instance_logger.debug("will sleep %s", suggested_sleep)
                time.sleep(suggested_sleep)
                mon()
            else:
                mon()

            restart_failed = False
            reset_failed = False


    def query(self, glob_pattern, include_incomplete_tasks=False):
        yield from self.state_file_tracker.load_tasks_for_query(
            glob_pattern, include_non_completed=include_incomplete_tasks
        )

    def query_all_tasks_by_key(self):
        return {
            t.key: t
            for t in self.query("*", include_incomplete_tasks=True)
        }

    def lookup_single_task_or_none(self, task_key, include_incomplete_tasks=False):
        return self.state_file_tracker.load_single_task_or_none(
            task_key, include_non_completed=include_incomplete_tasks
        )

    def lookup_single_task(self, task_key, include_incomplete_tasks=False):
        task = self.lookup_single_task_or_none(task_key, include_incomplete_tasks)
        if task is not None:
            return task
        else:
            raise Exception(f"expected a task with key {task_key}, found none")

    def regen_matching_tasks(self, task_key_glob_filter="*", log_handler=None):
        self._regen_tasks(lambda key: fnmatch.fnmatch(key, task_key_glob_filter), cli_tail_logger=None)

    def regen_task(self, task_key, cli_tail_logger=None):
        self._regen_tasks(lambda key: fnmatch.fnmatch(key, task_key), at_most_one=True, cli_tail_logger=cli_tail_logger)

    def regen_tasks_with_keys(self, task_keys):
        self._regen_tasks(lambda key: key in task_keys, cli_tail_logger=None)

    def _regen_tasks(self, accept_key, at_most_one=False, cli_tail_logger=None):

        class BridgeHandler(logging.Handler):
            def __init__(self, target_logger):
                super().__init__()
                self.target_logger = target_logger
                self.all_paths_in_pythonpath = sorted(sys.path, key=len, reverse=True)

            def emit(self, record):
                def path_in_src_relative_to_pythonpath(record):
                    relative_path = record.pathname
                    for path in self.all_paths_in_pythonpath:
                        if record.pathname.startswith(path):
                            relative_path = os.path.relpath(record.pathname, path)
                            break
                    return relative_path
                p = path_in_src_relative_to_pythonpath(record)
                record.__dict__['srz'] = f"{p} line {record.lineno}"

                self.target_logger.handle(record)

        if cli_tail_logger is not None:
            bh = BridgeHandler(cli_tail_logger)
            self.instance_logger.addHandler(bh)

        state_machine = StateMachine(
            self.state_file_tracker,
            self.pipeline.task_generator,
            instance_logger=self.instance_logger
        )

        for task in state_machine.gen_all_tasks():
            if accept_key(task.key):
                self.state_file_tracker.create_true_state_if_new_else_fetch_from_memory(task, force_save=True)
                if at_most_one:
                    break


    def list_keys(self):
        state_machine = StateMachine(
            self.state_file_tracker,
            self.pipeline.task_generator,
            instance_logger=self.instance_logger
        )

        for task in state_machine.gen_all_tasks():
            yield task.key

    def iterate_key_state_steps(self, key_universe=None):
        state_machine = StateMachine(
            self.state_file_tracker,
            self.pipeline.task_generator,
            instance_logger=self.instance_logger
        )

        for task in state_machine.gen_all_tasks():
            
            if key_universe is not None:
                if task.key not in key_universe:
                    continue
                        
            state_file_path = self.state_file_tracker._find_state_file_path_in_task_control_dir(task.key)
            state_file = StateFile(task.key, None, self.state_file_tracker.pipeline_work_dir, path=state_file_path)

            yield task, state_file

    @staticmethod
    def write_status_db(pipeline_instance_dir, iterate_key_state_steps, logs_and_signature, instance_name=None,
                        as_tsv=False):
        """logs_and_signature(key, state, step) returns (drypipe_log, out_log, log_signature) of a task"""

        drypipe_dir = Path(pipeline_instance_dir, ".drypipe")

        if instance_name is None:
            instance_name = os.path.basename(os.path.abspath(pipeline_instance_dir))
        
        task_rows = []
        # small, kept in memory while task_rows is consumed by the insertion of task_status rows
        step_metrics_rows = []
        instance_state = None
        error = None

        def without_nul(log):
            # the sqlite3 shell's .import truncates a field at NUL
            return None if log is None else log.replace("\x00", "\ufffd")

        if not drypipe_dir.exists():
            instance_state = "missing .drypipe"
            drypipe_dir.mkdir()
        else:
            # a generator, so that the logs of all tasks are never in memory at once
            def gen_task_rows():
                nonlocal instance_state, error
                try:
                    for key, state, step in iterate_key_state_steps():
                        drypipe_log, out_log, signature = logs_and_signature(key, state, step)
                        step_metrics_rows.extend(step_metrics_rows_of(key))
                        yield instance_name, key, state, step, without_nul(drypipe_log), without_nul(out_log), signature
                    instance_state = "ok"
                except Exception:
                    instance_state = "digest failed"
                    error = traceback.format_exc()

            task_rows = gen_task_rows()

        def step_metrics_rows_of(key):
            # read even when --lean leaves out the logs of the task
            drypipe_log_file = drypipe_dir.joinpath(key, "drypipe.log")
            if not drypipe_log_file.exists():
                return []
            return [
                (instance_name, key, *(record[field] for field in STEP_RECORD_FIELDS))
                for record in step_records_in_log(drypipe_log_file)
            ]

        # instance_state and error are known only once task_rows has been consumed
        def instance_rows():
            return [(instance_name, instance_state, error)]

        if as_tsv:
            def write_tsv(file_name, rows):
                with open(drypipe_dir.joinpath(file_name), "w", newline="") as f:
                    # csv quoting, because the sqlite3 shell's .import also parses quoted fields in tabs mode,
                    # this keeps the tabs, newlines and quotes of logs and stack dumps from breaking rows
                    writer = csv.writer(f, delimiter="\t", lineterminator="\n")
                    writer.writerows(rows)

            write_tsv("task_status.tsv", task_rows)
            # a failed digest has no task rows, the ones written before the failure are dropped
            if instance_state == "digest failed":
                write_tsv("task_status.tsv", [])
                step_metrics_rows.clear()
            write_tsv("task_step_metrics.tsv", step_metrics_rows)
            write_tsv("instance_status.tsv", instance_rows())
            return

        with PipelineInstance.create_empty_status_db(drypipe_dir.joinpath("status.db")) as conn:
            conn.executemany("insert into task_status values (?, ?, ?, ?, ?, ?, ?)", task_rows)
            # a failed digest has no task rows, the ones inserted before the failure are dropped
            if instance_state == "digest failed":
                conn.execute("delete from task_status")
            else:
                conn.executemany("insert into task_step_metrics values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", step_metrics_rows)
            conn.executemany("insert into instance_status values (?, ?, ?)", instance_rows())

        conn.close()

    @staticmethod
    def create_empty_status_db(db_file):

        db_file.unlink(missing_ok=True)

        conn = sqlite3.connect(db_file)
        with conn:
            conn.execute("""
                create table task_status (
                    instance_name text,
                    key text,
                    state text,
                    step int,
                    drypipe_log text,
                    out_log text,
                    log_signature text
                )
            """)
            conn.execute("""
                create table task_step_metrics (
                    instance_name text,
                    key text,
                    step int,
                    started text,
                    ended text,
                    elapsed real,
                    cpus int,
                    cpu_time real,
                    cpu_eff real,
                    max_rss int,
                    exit_code int,
                    hostname text
                )
            """)
            conn.execute("""
                create table instance_status (
                    instance_name text,
                    state text,
                    error text
                )
            """)
            conn.execute("create index task_status_instance_name on task_status (instance_name)")
            conn.execute("create index task_status_state on task_status (state)")
            conn.execute("create index task_status_key on task_status (key)")
            conn.execute("create index task_status_instance_name_key on task_status (instance_name, key)")
            conn.execute("create index task_step_metrics_instance_name_key on task_step_metrics (instance_name, key)")

        return conn


class Monitor:
    def __init__(self, task_grouper=None):

        if task_grouper is None:
            self.task_grouper = lambda s: self.default_grouper(s)
        else:
            self.task_grouper = task_grouper

    def on_task_fail(self, state_file):
        pass

    def default_grouper(self, task_key):
        if "." in task_key:
            task_group_key = task_key.split(".", 1)[0]
            task_group_key = f"{task_group_key}.*"
            return task_group_key
        else:
            return task_key

    def dump(self, state_file_tracker):

        for task_group, state_counts in self.produce_report(state_file_tracker.all_state_files()):
            dump_counts = ",".join([
                f"{s}: {c}" for s, c in state_counts
            ])
            #print(f"{task_group}: ({dump_counts})")

    def produce_report(self, all_state_files):
        def g():
            for state_file in all_state_files:
                key, state, _ = state_file.key_state_step()

                task_group_key = self.task_grouper(key)

                if state.startswith("_"):
                    state = "launched"

                yield task_group_key, state

        def gf(t):
            task_group_key, state = t
            return task_group_key

        for task_group, states in groupby(sorted(g(), key=gf), key=gf):
            yield task_group, [
                (state, len(list(all_states)))
                for state, all_states in groupby(sorted([s for _, s in states]))
            ]
