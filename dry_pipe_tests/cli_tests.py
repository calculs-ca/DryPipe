import contextlib
import fcntl
import glob
import inspect
import io
import itertools
import json
import math
import os.path
import re
import shlex
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
import unittest
import unittest.mock
from pathlib import Path

from dry_pipe import DryPipe, TaskConf
from dry_pipe.array_launch_loop import LaunchLoop, LoopLock, account_of_sbatch_options
from dry_pipe.cli import Cli, CliUsageError, CliUserError, _signature_numbers
from dry_pipe.task_selector import KeyLists
from dry_pipe.core_lib import UpstreamTasksNotCompleted
from dry_pipe.pipeline import Pipeline
from dry_pipe.task_classifier import lazy_task_inputs_outputs
from dry_pipe.task_process import TaskProcess

from dry_pipe_tests.base_pipeline_test import BasePipelineTest
from dry_pipe_tests.pipeline_tests_with_slurm_mockup import PipelineWithSlurmArray
from dry_pipe.slurm_arrays import ArrayTaskManager
from dry_pipe_tests.test_utils import TestSandboxDir
from dry_pipe_tests.pipeline_tests_with_slurm_arrays import PipelineWithSlurmArrayForRealSlurmTest, \
    PipelineWithSlurmArrayForRestarts, dag_simple_array, tc_ar


def simple_array_pipeline():
    return DryPipe.create_pipeline(dag_simple_array)


def _child_number(key):
    m = re.match(r"t(\d+)$", key)
    return None if m is None else int(m.group(1))


def func_filter_even_children():
    """factory: selects the even numbered children of dag_simple_array (t02, t04, ...), excludes parent 'ap'"""
    def f(key, state_name, step):
        n = _child_number(key)
        return n is not None and n % 2 == 0
    return f


def func_filter_children_above(threshold):
    """factory with an argument: selects children whose number is strictly above threshold"""
    def f(key, state_name, step):
        n = _child_number(key)
        return n is not None and n > threshold
    return f


def create_cli(*args, **kwargs):
    test = args[0]

    env = {
        "DRYPIPE_TASK_DEBUG": test.is_log_level_debug().__str__(),
        "DRYPIPE_INSTANCE_DEBUG": test.is_log_level_debug().__str__(),
        "DRYPIPE_SERVICE_SLEEP_SCHEDULE": test.custom_sleep_schedule()
    }

    if "env" in kwargs:
        env.update(kwargs["env"])

    args = args[1:]

    return Cli(args, env=env, test_mode=True)

def test_cli(*args, **kwargs):    
    create_cli(*args, **kwargs).invoke()

def pipeline_with_slurm_array_1():
    t = PipelineWithSlurmArrayForRealSlurmTest()
    return DryPipe.create_pipeline(
        lambda dsl: t.dag_gen(dsl),
        pipeline_code_dir=t.pipeline_code_dir
    )

def pipeline_with_slurm_array_2():
    t = PipelineWithSlurmArray()
    return DryPipe.create_pipeline(
        lambda dsl: t.dag_gen(dsl),
        pipeline_code_dir=t.pipeline_code_dir
    )


class CliArrayTests1(PipelineWithSlurmArrayForRealSlurmTest):

    def setUp(self):
        pass

    def create_prepare_and_run_pipeline(self, d, until_patterns=["*"]):
        pipeline_instance = self.create_pipeline_instance(d.sandbox_dir)
        pipeline_instance.run_sync(until_patterns, sleep_schedule=self.custom_sleep_schedule_parsed())
        return pipeline_instance


    def do_validate(self, pipeline_instance):
        self.validate({
            task.key: task
            for task in pipeline_instance.query("*")
        })

    def test_complete_run(self):
        d = TestSandboxDir(self)

        test_cli(
            self,
            'run',
            f'--pipeline-instance-dir={d.sandbox_dir}',
            f'--generator=dry_pipe_tests.cli_tests:pipeline_with_slurm_array_1'
        )

        pipeline_instance = self.create_pipeline_instance(d.sandbox_dir)

        self.do_validate(pipeline_instance)


    def test_array_launch_one_complete_array(self):

        d = TestSandboxDir(self)

        pipeline_with_slurm_array_1_modfunc = 'dry_pipe_tests.cli_tests:pipeline_with_slurm_array_1'
        test_cli(
            self,
            'prepare',
            f'--pipeline-instance-dir={d.sandbox_dir}',
            f'--generator={pipeline_with_slurm_array_1_modfunc}'
        )

        pipeline_instance = Pipeline.load_from_module_func(
            pipeline_with_slurm_array_1_modfunc
        ).create_pipeline_instance(d.sandbox_dir, instance_log_level=self.instance_log_level())

        # ensure no task has been executed
        for k, task in pipeline_instance.query_all_tasks_by_key().items():
            self.assertIn(task.state_name(), {'state.ready', 'state.waiting'})

        test_cli(
            self,
            'array-submit', '--yes',
            f'-pid={pipeline_instance.state_file_tracker.pipeline_instance_dir}',
            f'--generator={pipeline_with_slurm_array_1_modfunc}',
            '-k=array-parent'
        )

        time.sleep(5)    

            
        self.do_validate(pipeline_instance)

    def _get_job_files(self, pipeline_instance, array_task_key):
        p = os.path.join(
            pipeline_instance.state_file_tracker.pipeline_instance_dir, ".drypipe", array_task_key, "array.*.job.*")
        return list(glob.glob(p))

    def _test_array_launch_one_task_in_array(self):
        pipeline_instance = self.create_prepare_and_run_pipeline(TestSandboxDir(self))

        test_cli(
            self,
            'array-submit', '--yes',
            '--pipeline-instance-dir', pipeline_instance.state_file_tracker.pipeline_instance_dir,
            '--task-key', 'array-parent',
            '--limit', '1'
        )

        self.assertEqual(
            len(self._get_job_files(pipeline_instance,"array-parent")),
            1
        )

        Cli([
            'array-submit', '--yes',
            '--task-key', 'array-parent'
        ], env={
            "DRYPIPE_PIPELINE_INSTANCE_DIR": pipeline_instance.state_file_tracker.pipeline_instance_dir
        }).invoke(test_mode=True)

        self.assertEqual(
            len(self._get_job_files(pipeline_instance, "array-parent")),
            2
        )

        self.do_validate(pipeline_instance)

    def _test_array_launch_3_chunks(self):
        pipeline_instance = self.create_prepare_and_run_pipeline(TestSandboxDir(self))

        for _ in [1, 1, 1]:
            test_cli(
                self,
                'array-submit', '--yes',
                '--pipeline-instance-dir', pipeline_instance.state_file_tracker.pipeline_instance_dir,
                '--task-key', 'array-parent',
                '--limit=1'
            )

        self.assertEqual(
            len(self._get_job_files(pipeline_instance,"array-parent")),
            3
        )

        self.do_validate(pipeline_instance)


class CliTestsPipelineWithSlurmArrayForRestarts(PipelineWithSlurmArrayForRestarts):

    def create_prepare_and_run_pipeline(self, d, until_patterns=["*"]):
        pipeline_instance = self.create_pipeline_instance(d.sandbox_dir)
        pipeline_instance.run_sync(until_patterns, sleep_schedule=self.custom_sleep_schedule_parsed())
        return pipeline_instance

    def test_array_restart(self):
        pipeline_instance = self.create_prepare_and_run_pipeline(TestSandboxDir(self))

        pid = pipeline_instance.state_file_tracker.pipeline_instance_dir
        test_cli(
            self,
            'array-submit', '--yes',
            f'--pipeline-instance-dir={pid}',
            '--task-key=array_parent'
        )

        for task in pipeline_instance.query("t_*", include_incomplete_tasks=True):
            self.assertEqual("state.failed.1", task.state_name())

        Path(f"{pid}/output/t_1/ok").touch()

        test_cli(
            self,
            'restart-failed-array-tasks',
            f'--pipeline-instance-dir={pid}',
            '--task-key=array_parent',
            '--include-pre-launch',
            '--wait'
        )

        for task in pipeline_instance.query("t_1", include_incomplete_tasks=True):
            self.assertEqual("state.completed", task.state_name())
            self.assertEqual(1, int(task.outputs.r))
            self.assertEqual(1, int(task.outputs.r2))


        for task in pipeline_instance.query("t_2", include_incomplete_tasks=True):
            self.assertEqual("state.failed.1", task.state_name())

        Path(f"{pid}/output/t_2/ok").touch()

        test_cli(
            self,
            'restart-failed-array-tasks',
            f'--pipeline-instance-dir={pid}',
            '--task-key=array_parent',
            '--wait'
        )

        for task in pipeline_instance.query("t_2", include_incomplete_tasks=True):
            self.assertEqual("state.completed", task.state_name())
            self.assertEqual(4, int(task.outputs.r))
            self.assertEqual(2, int(task.outputs.r2))




class CliTestsPipelineWithSlurmArray(PipelineWithSlurmArray):

    def create_prepare_and_run_pipeline(self, d, until_patterns=["*"]):
        pipeline_instance = self.create_pipeline_instance(d.sandbox_dir)
        pipeline_instance.run_sync(until_patterns, sleep_schedule=self.custom_sleep_schedule_parsed())
        return pipeline_instance

    def do_validate(self, pipeline_instance):
        self.validate({
            task.key: task
            for task in pipeline_instance.query("*")
        })

    def test_run_pipeline(self):
        pass

    def _test_cli_generated_array_parents(self):
        pipeline_instance = self.create_prepare_and_run_pipeline(TestSandboxDir(self))

        def create_parent_task(parent_task_key, match):
            test_cli(
                self,
                'create-array-parent',
                '--pipeline-instance-dir', pipeline_instance.state_file_tracker.pipeline_instance_dir,
                parent_task_key, match,
                '--slurm-account=dummy', '--force'
            )

        self.assertRaises(UpstreamTasksNotCompleted, lambda: create_parent_task('p1', 't_a_*'))

        test_cli(
            self,
            'task',
            '--pipeline-instance-dir', pipeline_instance.state_file_tracker.pipeline_instance_dir,
            f'{pipeline_instance.state_file_tracker.pipeline_instance_dir}/.drypipe/z',
            '--wait'
        )

        create_parent_task('p1', 't_a_*')

        def keys_p1(parent_task_key):
            kf = os.path.join(pipeline_instance.state_file_tracker.pipeline_work_dir, parent_task_key, "task-keys.tsv")
            with open(kf) as f:
                for l in f.readlines():
                    l = l.strip()
                    if l != "":
                        yield l.strip()

        self.assertEqual({k for k in keys_p1('p1')}, {'t_a_2', 't_a_1'})

        def run_parent_task(parent_task_key):
            test_cli(
                self,
                'task',
                '--pipeline-instance-dir', pipeline_instance.state_file_tracker.pipeline_instance_dir,
                f'{pipeline_instance.state_file_tracker.pipeline_instance_dir}/.drypipe/{parent_task_key}',
                '--wait'
            )

        run_parent_task('p1')

        for task in pipeline_instance.query("t_a_*", include_incomplete_tasks=True):
            self.assertEqual("state.completed", task.state_name())

        create_parent_task('p2', 't_*')

        self.assertEqual({k for k in keys_p1('p2')}, {'t_b_2', 't_b_1'})

        test_cli(
            self,
            'array-submit', '--yes',
            f'--pipeline-instance-dir={pipeline_instance.state_file_tracker.pipeline_instance_dir}',
            '--task-key=p2',
            '--limit=1'
        )

        test_cli(
            self,
            'array-submit', '--yes',
            f'--pipeline-instance-dir={pipeline_instance.state_file_tracker.pipeline_instance_dir}',
            '--task-key=p2',
            '--limit=1'
        )

        atm = ArrayTaskManager(TaskProcess(
            os.path.join(pipeline_instance.state_file_tracker.pipeline_work_dir, "p2")
        ))

        self.assertEqual(
            {task_key: state for task_key, state in atm.list_array_states()},
            {"t_b_1": "state.completed", "t_b_2": "state.completed"}
        )

        self.do_validate(pipeline_instance)


class CliTestScenario2(PipelineWithSlurmArray):


    def test_array_submit_with_filter(self):
        d = TestSandboxDir(self)

        test_cli(
            self,
            'prepare',
            '--pipeline-instance-dir', d.sandbox_dir,
            '--generator', 'dry_pipe_tests.cli_tests:pipeline_with_slurm_array_2'
        )
        
        test_cli(
            self,
            'array-submit', '--yes',
            '-k=array_parent',
            '--pipeline-instance-dir', d.sandbox_dir,
            '--generator', 'dry_pipe_tests.cli_tests:pipeline_with_slurm_array_2',
            '--where-key=t_a*'
        )

        c = create_cli(
            self,
            'array-submit', '--yes',
            '-k=array_parent',
            '--pipeline-instance-dir', d.sandbox_dir,
            '--generator', 'dry_pipe_tests.cli_tests:pipeline_with_slurm_array_2',
            '--where-key=t_a*',
            '--sbatch-options=--mem=20 --account=x'
        )   

        c.parse_args()
        

        original_options = ["--mem=10"]

        overriden_options = c.sbatch_options_overrider_func_if_option_exists()(original_options)

        self.assertSetEqual(
            set(overriden_options),
            {'--mem=20', '--account=x'}
        )


    def _test_run_until(self):
        d = TestSandboxDir(self)

        test_cli(
            self,
            'run',
            '--pipeline-instance-dir', d.sandbox_dir,
            '--generator', 'dry_pipe_tests.cli_tests:pipeline_with_slurm_array_2',
            '--until', 't_a*'
        )


class CliTestArraySubmitTasksPerJob(BasePipelineTest):
    """
    Tests --tasks-per-job, using dag_simple_array (11 children, t01..t11) as the
    pipeline definition: with --tasks-per-job=3, the 11 children should be bundled
    into ceil(11/3)=4 slurm array slots, instead of one slot per child.
    """

    generator = 'dry_pipe_tests.cli_tests:simple_array_pipeline'
    tasks_per_job = 3
    number_of_children = 11

    def test_run_pipeline(self):
        pass

    def test_array_submit_with_tasks_per_job(self):

        d = TestSandboxDir(self)

        test_cli(
            self,
            'prepare',
            f'--pipeline-instance-dir={d.sandbox_dir}',
            f'--generator={self.generator}'
        )

        test_cli(
            self,
            'array-submit', '--yes',
            f'-pid={d.sandbox_dir}',
            f'--generator={self.generator}',
            '-k=ap',
            f'--tasks-per-job={self.tasks_per_job}',
            '--wait'
        )

        # all children are now complete, running the array-parent task itself
        # makes it observe that and transition to state.completed
        test_cli(
            self,
            'task',
            f'--pipeline-instance-dir={d.sandbox_dir}',
            '--task-key=ap',
            '--wait'
        )

        pipeline_instance = Pipeline.load_from_module_func(self.generator).create_pipeline_instance(
            d.sandbox_dir, instance_log_level=self.instance_log_level()
        )

        tasks_by_keys = pipeline_instance.query_all_tasks_by_key()

        array_task_id_of = {}

        for i in range(1, self.number_of_children + 1):
            task_key = f"t{i:02d}"
            task = tasks_by_keys[task_key]

            self.assertTrue(task.is_completed(), f"{task_key}: {task.state_name()}")
            self.assertEqual(int(task.outputs.r), i * 2)

            drypipe_log = Path(d.sandbox_dir, ".drypipe", task_key, "drypipe.log")
            with open(drypipe_log) as f:
                log_content = f.read()

            m = re.search(r"SLURM_ARRAY_TASK_ID: (\d+)", log_content)
            self.assertIsNotNone(m, f"no SLURM_ARRAY_TASK_ID logged for {task_key}")
            array_task_id_of[task_key] = m.group(1)

        self.assertTrue(tasks_by_keys["ap"].is_completed())

        children_by_array_task_id = {}
        for task_key, array_task_id in array_task_id_of.items():
            children_by_array_task_id.setdefault(array_task_id, []).append(task_key)

        expected_array_size = math.ceil(self.number_of_children / self.tasks_per_job)

        self.assertEqual(
            len(children_by_array_task_id),
            expected_array_size,
            f"expected {expected_array_size} packed slurm array slots for "
            f"{self.number_of_children} tasks with tasks-per-job={self.tasks_per_job}, "
            f"got {len(children_by_array_task_id)}: {children_by_array_task_id}"
        )

        for array_task_id, children in children_by_array_task_id.items():
            self.assertLessEqual(
                len(children), self.tasks_per_job,
                f"slurm array slot {array_task_id} got {len(children)} packed tasks, "
                f"more than tasks-per-job={self.tasks_per_job}: {children}"
            )


class CliArraySubmitFilterFromTests(BasePipelineTest):

    generator = 'dry_pipe_tests.cli_tests:simple_array_pipeline'

    def test_run_pipeline(self):
        pass

    def test_array_submit_only_the_keys_of_filter_from(self):
        d = TestSandboxDir(self)
        test_cli(self, 'prepare', f'--pipeline-instance-dir={d.sandbox_dir}', f'--generator={self.generator}')

        keys_file = Path(d.sandbox_dir, "keys.txt")
        keys_file.write_text("t02\nt05\n")

        test_cli(
            self, 'array-submit', '--yes', f'-pid={d.sandbox_dir}', f'--generator={self.generator}', '-k=ap',
            f'--where-key=@{keys_file}', '--wait'
        )

        tasks_by_keys = Pipeline.load_from_module_func(self.generator).create_pipeline_instance(
            d.sandbox_dir, instance_log_level=self.instance_log_level()
        ).query_all_tasks_by_key()

        completed_children = sorted(
            key for key, task in tasks_by_keys.items() if key != "ap" and task.is_completed()
        )
        self.assertEqual(completed_children, ['t02', 't05'])


class CliGrepLogsTests(BasePipelineTest):

    generator = 'dry_pipe_tests.cli_tests:simple_array_pipeline'

    def test_run_pipeline(self):
        pass

    def test_logs_without_match_are_skipped(self):
        d = TestSandboxDir(self)
        test_cli(self, 'prepare', f'--pipeline-instance-dir={d.sandbox_dir}', f'--generator={self.generator}')
        Path(d.sandbox_dir, ".drypipe", "t01", "out.log").write_text("nothing here\n")
        Path(d.sandbox_dir, ".drypipe", "t02", "out.log").write_text("java.lang.OutOfMemoryError\n")

        # grep writes to the process' stdout, not to Cli.output
        grep_logs = subprocess.run(
            [sys.executable, "-m", "dry_pipe.cli", "grep-logs", f"--pipeline-instance-dir={d.sandbox_dir}",
             f"--generator={self.generator}", "--grep-expr=OutOfMemoryError"],
            capture_output=True, text=True, env={**os.environ, "PYTHONPATH": os.pathsep.join(sys.path)}
        )

        self.assertEqual(grep_logs.returncode, 0, grep_logs.stderr)
        self.assertEqual(grep_logs.stdout, "java.lang.OutOfMemoryError\n")


class CliSummaryExcludedTests(BasePipelineTest):

    generator = 'dry_pipe_tests.cli_tests:simple_array_pipeline'

    def test_run_pipeline(self):
        pass

    def _summary(self, d, *args):
        c = create_cli(self, *args, f'--pipeline-instance-dir={d.sandbox_dir}', f'--generator={self.generator}')
        c.output = io.StringIO()
        c.invoke()
        return c.output.getvalue().splitlines()[-1].split()

    def _prepare_with_task_set(self, rules):
        d = TestSandboxDir(self)
        test_cli(self, 'prepare', f'--pipeline-instance-dir={d.sandbox_dir}', f'--generator={self.generator}')
        Path(d.sandbox_dir, "drypipe-task-set.rules").write_text(rules)
        return d

    def test_summary_counts_excluded_tasks(self):
        d = self._prepare_with_task_set("- t02\n- t05\n- t07\n")
        self.assertEqual(self._summary(d, 'summary'), ["excluded", "3"])

    def test_array_summary_counts_excluded_children(self):
        d = self._prepare_with_task_set("- t02\n- t05\n")
        self.assertEqual(self._summary(d, 'array-summary', '--task-key=ap'), ["excluded", "2"])

    def test_summary_without_task_set_has_no_excluded_row(self):
        d = TestSandboxDir(self)
        test_cli(self, 'prepare', f'--pipeline-instance-dir={d.sandbox_dir}', f'--generator={self.generator}')
        self.assertNotEqual(self._summary(d, 'summary')[0], "excluded")


class CliFrozenTaskSetTests(BasePipelineTest):

    generator = 'dry_pipe_tests.cli_tests:simple_array_pipeline'

    def test_run_pipeline(self):
        pass

    def _frozen_instance(self, task_set_rules=None):
        d = TestSandboxDir(self)
        test_cli(self, 'prepare', f'--pipeline-instance-dir={d.sandbox_dir}', f'--generator={self.generator}')
        if task_set_rules is not None:
            Path(d.sandbox_dir, "drypipe-task-set.rules").write_text(task_set_rules)
        test_cli(self, 'freeze-task-set', f'--pipeline-instance-dir={d.sandbox_dir}', f'--generator={self.generator}')
        return d

    def _invoke(self, *args, stdin=None):
        """(stdout, stderr) of the command, stdin is not a terminal unless given one"""
        c = create_cli(self, *args)
        c.output = io.StringIO()
        stdout, stderr = io.StringIO(), io.StringIO()
        with unittest.mock.patch.object(sys, "stdin", stdin or io.StringIO()), \
                contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            c.invoke()
        return c.output.getvalue() + stdout.getvalue(), stderr.getvalue()

    def _status(self, d, *args):
        return self._invoke('status', f'--pipeline-instance-dir={d.sandbox_dir}', *args)[0]

    def test_freeze_saves_all_keys_with_the_array_of_children(self):
        d = self._frozen_instance(task_set_rules="- t02\n")
        lines = Path(d.sandbox_dir, "drypipe-frozen-keys.tsv").read_text().splitlines()
        self.assertEqual(lines, [*(f"t{i:02d}\tap" for i in range(1, 12)), "ap"])

    def test_frozen_status_is_the_generator_status_without_generator(self):
        d = self._frozen_instance()
        self.assertEqual(self._status(d), self._status(d, f'--generator={self.generator}', '--task-set=@ALL'))

    def test_frozen_status_shows_current_states(self):
        d = self._frozen_instance()
        self._invoke('set-state', f'--pipeline-instance-dir={d.sandbox_dir}', '--state=completed', '--where-key=t03')
        self.assertIn("t03\tcompleted", self._status(d))

    def test_frozen_summary_counts_excluded_tasks(self):
        d = self._frozen_instance()
        Path(d.sandbox_dir, "drypipe-task-set.rules").write_text("- t02\n- t05\n- t07\n")
        out, _ = self._invoke('summary', f'--pipeline-instance-dir={d.sandbox_dir}')
        self.assertEqual(out.splitlines()[-1].split(), ["excluded", "3"])

    def test_frozen_array_summary_counts_excluded_children(self):
        d = self._frozen_instance()
        Path(d.sandbox_dir, "drypipe-task-set.rules").write_text("- t02\n- t05\n")
        out, _ = self._invoke('array-summary', f'--pipeline-instance-dir={d.sandbox_dir}', '--task-key=ap')
        self.assertEqual(out.splitlines()[-1].split(), ["excluded", "2"])

    def test_read_commands_give_the_generator_output(self):
        d = TestSandboxDir(self)
        pid = f'--pipeline-instance-dir={d.sandbox_dir}'
        test_cli(self, 'prepare', pid, f'--generator={self.generator}')
        Path(d.sandbox_dir, "drypipe-task-set.rules").write_text("- t02\n")
        self._invoke('set-state', pid, f'--generator={self.generator}', '--state=failed', '--where-key=t05')
        Path(d.sandbox_dir, ".drypipe", "t05", "out.log").write_text("java.lang.OutOfMemoryError: Java heap space\n")
        failures_dir = Path(d.sandbox_dir, "failures")

        # (command, has output): the tasks have no logs except t05, and never ran, so some commands output nothing
        read_commands = [
            (['status'], True),
            (['list'], True),
            (['list-keys'], True),
            (['summary'], True),
            (['array-summary', '--task-key=ap'], True),
            (['status', '--where-state=failed'], True),
            (['status-db', '--tsv'], True),
            (['report', 'failures', f'--dir={failures_dir}'], True),
            (['report', 'times'], False),
            (['report', 'resource-usage'], True),
            (['tail-logs', '--where-state=waiting'], False),
            (['grep-logs', '--grep-expr=x'], False)
        ]

        def output_and_written_files(*args):
            """stdout, followed by the files written by status-db --tsv and report failures, deleted once read"""
            out, err = self._invoke(*args)
            written_files = sorted([*Path(d.sandbox_dir, ".drypipe").glob("*.tsv"), *failures_dir.glob("*")])
            written = "".join(f"\n{f.name}:\n{f.read_text()}" for f in written_files)
            for f in written_files:
                f.unlink()
            return out + written, err

        generator_outputs = [
            output_and_written_files(*command, pid, f'--generator={self.generator}')[0] for command, _ in read_commands
        ]
        test_cli(self, 'freeze-task-set', pid, f'--generator={self.generator}')

        for (command, has_output), generator_output in zip(read_commands, generator_outputs):
            with self.subTest(command=command):
                out, err = output_and_written_files(*command, pid)
                self.assertEqual(out != "", has_output)
                self.assertEqual(out, generator_output)
                self.assertIn("warning: tasks from frozen list", err)

    def test_rewind_and_reset_change_frozen_tasks(self):
        d = self._frozen_instance()
        pid = f'--pipeline-instance-dir={d.sandbox_dir}'
        self._invoke('set-state', pid, '--state=failed', '--where-key=t03,t04')

        _, err = self._invoke('rewind', pid, '--at-step=0', '--where-key=t03')
        self.assertIn("tasks from frozen list", err)
        self.assertIn("t03\tready\t0", self._status(d))

        _, err = self._invoke('reset', pid, '--where-key=t04')
        self.assertIn("tasks from frozen list", err)
        self.assertFalse(Path(d.sandbox_dir, ".drypipe", "t04").exists())
        self.assertIn("t04\twaiting", self._status(d))

    def test_selection_explanation_says_frozen(self):
        d = self._frozen_instance()
        _, err = self._invoke('status', f'--pipeline-instance-dir={d.sandbox_dir}', '--where-key=t03')
        self.assertTrue(err.splitlines()[0].startswith("generator (frozen)"), err)

    def test_read_command_warns_after_its_output(self):
        d = self._frozen_instance()
        _, err = self._invoke('list-keys', f'--pipeline-instance-dir={d.sandbox_dir}')
        frozen_keys = Path(d.sandbox_dir, "drypipe-frozen-keys.tsv")
        self.assertEqual(
            err.splitlines()[-1],
            f"warning: tasks from frozen list {frozen_keys} (delete it to run DAG generator instead)"
        )

    def test_write_command_asks_to_continue(self):
        d = self._frozen_instance()
        set_state = ['set-state', f'--pipeline-instance-dir={d.sandbox_dir}', '--state=completed', '--where-key=t03']
        _, err = self._invoke(*set_state, stdin=TerminalStdin("n\n"))
        self.assertIn("continue ?", err)
        self.assertIn("t03\twaiting", self._status(d))
        self._invoke(*set_state, '--yes', stdin=TerminalStdin(""))
        self.assertIn("t03\tcompleted", self._status(d))

    def test_run_fails_without_a_terminal(self):
        d = self._frozen_instance()
        with self.assertRaisesRegex(CliUserError, "drypipe-frozen-keys.tsv, run needs the DAG generator"):
            self._invoke('run', f'--pipeline-instance-dir={d.sandbox_dir}', f'--generator={self.generator}')

    def _prepare_answering(self, answer):
        d = self._frozen_instance()
        _, err = self._invoke(
            'prepare', f'--pipeline-instance-dir={d.sandbox_dir}', f'--generator={self.generator}',
            stdin=TerminalStdin(answer)
        )
        self.assertIn("(u)nfreeze, (q)uit, (i)gnore the frozen list this time ? [q]", err)
        return Path(d.sandbox_dir, "drypipe-frozen-keys.tsv").exists()

    def test_prepare_unfreeze(self):
        self.assertFalse(self._prepare_answering("u\n"))

    def test_prepare_ignore_keeps_the_frozen_keys(self):
        self.assertTrue(self._prepare_answering("i\n"))

    def test_unfreeze_deletes_the_frozen_keys(self):
        d = self._frozen_instance()
        test_cli(self, 'unfreeze-task-set', f'--pipeline-instance-dir={d.sandbox_dir}')
        self.assertFalse(Path(d.sandbox_dir, "drypipe-frozen-keys.tsv").exists())
        with self.assertRaisesRegex(CliUsageError, "--generator is required"):
            self._status(d)


class TerminalStdin(io.StringIO):
    def isatty(self):
        return True


class CliArraySubmitConfirmationTests(BasePipelineTest):

    generator = 'dry_pipe_tests.cli_tests:simple_array_pipeline'

    def test_run_pipeline(self):
        pass

    def _array_submit_answering(self, answer):
        """array-submit of t02 and t05, answering the confirmation, returns (prompt, completed children, array files)"""
        d = TestSandboxDir(self, other_func=inspect.stack()[1].function)
        d.delete_sandbox()
        test_cli(self, 'prepare', f'--pipeline-instance-dir={d.sandbox_dir}', f'--generator={self.generator}')

        keys_file = Path(d.sandbox_dir, "keys.txt")
        keys_file.write_text("t02\nt05\n")

        stderr = io.StringIO()
        with unittest.mock.patch('sys.stdin', io.StringIO(answer)), unittest.mock.patch('sys.stderr', stderr):
            test_cli(
                self, 'array-submit', f'-pid={d.sandbox_dir}', f'--generator={self.generator}', '-k=ap',
                f'--where-key=@{keys_file}', '--wait'
            )

        tasks_by_keys = Pipeline.load_from_module_func(self.generator).create_pipeline_instance(
            d.sandbox_dir, instance_log_level=self.instance_log_level()
        ).query_all_tasks_by_key()
        completed_children = sorted(key for key, task in tasks_by_keys.items() if key != "ap" and task.is_completed())
        array_files = sorted(Path(d.sandbox_dir, ".drypipe", "ap").glob("array.*.tsv"))

        return stderr.getvalue(), completed_children, array_files

    def test_submits_when_confirmed(self):
        prompt, completed_children, array_files = self._array_submit_answering("y\n")

        self.assertIn("Will submit slurm array with 2 tasks", prompt)
        self.assertEqual(completed_children, ['t02', 't05'])
        self.assertEqual([f.name for f in array_files], ['array.0.tsv'])
        # N in the prompt is the key count of the array file
        self.assertEqual(array_files[0].read_text().split(), ['t02', 't05'])

    def test_nothing_submitted_when_not_confirmed(self):
        for answer in ["n\n", "\n", ""]:
            with self.subTest(repr(answer)):
                prompt, completed_children, array_files = self._array_submit_answering(answer)

                self.assertIn("Will submit slurm array with 2 tasks", prompt)
                self.assertIn("nothing submitted", prompt)
                self.assertEqual(completed_children, [])
                self.assertEqual(array_files, [])


def dag_array_with_input_files(dsl):
    children = [
        dsl.task(
            key=f"t{i}", is_slurm_array_child=True, task_conf=tc_ar()
        ).inputs(
            f=dsl.file(f"inputs/{i}.txt")
        ).calls("""
            #!/usr/bin/env bash
            cat $f
        """)()
        for i in range(1, 4)
    ]

    yield from children

    yield dsl.task(key="ap", task_conf=tc_ar()).slurm_array_parent(children_tasks=children)()


def array_with_input_files_pipeline():
    return DryPipe.create_pipeline(dag_array_with_input_files)


class CliArraySubmitMissingInputFilesTests(BasePipelineTest):
    """only t1 of t1, t2, t3 has its input file"""

    generator = 'dry_pipe_tests.cli_tests:array_with_input_files_pipeline'

    def test_run_pipeline(self):
        pass

    def _array_submit_answering(self, answer, *extra_args):
        """returns (stderr, task keys of the submitted array files)"""
        d = TestSandboxDir(self, other_func=inspect.stack()[1].function)
        d.delete_sandbox()
        test_cli(self, 'prepare', f'--pipeline-instance-dir={d.sandbox_dir}', f'--generator={self.generator}')

        Path(d.sandbox_dir, "inputs").mkdir()
        Path(d.sandbox_dir, "inputs", "1.txt").write_text("1")

        stderr = io.StringIO()
        with unittest.mock.patch('sys.stdin', io.StringIO(answer)), unittest.mock.patch('sys.stderr', stderr):
            test_cli(
                self, 'array-submit', f'-pid={d.sandbox_dir}', f'--generator={self.generator}', '-k=ap', *extra_args
            )

        array_files = sorted(Path(d.sandbox_dir, ".drypipe", "ap").glob("array.*.tsv"))

        return stderr.getvalue(), [f.read_text().split() for f in array_files]

    def test_excludes_tasks_with_missing_input_files(self):
        stderr, submitted = self._array_submit_answering("1\ny\n")

        self.assertIn("warning: 2 tasks have missing input files", stderr)
        self.assertEqual(submitted, [['t1']])

    def test_submits_tasks_with_missing_input_files_anyway(self):
        stderr, submitted = self._array_submit_answering("2\ny\n")

        self.assertIn("warning: 2 tasks have missing input files", stderr)
        self.assertEqual(submitted, [['t1', 't2', 't3']])

    def test_exits(self):
        stderr, submitted = self._array_submit_answering("3\n")

        self.assertIn("nothing submitted", stderr)
        self.assertEqual(submitted, [])

    def test_excludes_without_choices_with_yes(self):
        stderr, submitted = self._array_submit_answering("", "--yes")

        self.assertIn("warning: 2 tasks have missing input files", stderr)
        self.assertNotIn("choice ?", stderr)
        self.assertEqual(submitted, [['t1']])

    def _loop_answering(self, answer, *extra_args):
        with unittest.mock.patch('dry_pipe.cli.count_queued_jobs', lambda account, timeout_secs: 0):
            return self._array_submit_answering(
                answer, '--loop', '--max-queued=10', '--margin=0', '--min-batch=1', '--where-key=t*', *extra_args
            )

    def test_loop_excludes_tasks_with_missing_input_files(self):
        stderr, submitted = self._loop_answering("1\ny\n")

        self.assertIn("warning: 2 tasks have missing input files", stderr)
        self.assertEqual(submitted, [['t1']])

    def test_loop_submits_tasks_with_missing_input_files_anyway(self):
        stderr, submitted = self._loop_answering("2\ny\n")

        self.assertEqual(submitted, [['t1', 't2', 't3']])

    def test_loop_exits(self):
        stderr, submitted = self._loop_answering("3\n")

        self.assertIn("nothing submitted", stderr)
        self.assertEqual(submitted, [])

    def test_loop_excludes_without_choices_with_yes(self):
        stderr, submitted = self._loop_answering("", "--yes")

        self.assertNotIn("choice ?", stderr)
        self.assertEqual(submitted, [['t1']])


class FilterFromTests(unittest.TestCase):

    analysis_file = """## Error signatures

3 tasks, 2 signatures

| # | tasks | signature |
|---:|---:|---|
| 1 | 2 | `ValueError: bad \\| value <n>` |
| 2 | 1 | `KeyError: <str>` |

## Tails

### 1. t1 (signature 1)

last step of .drypipe/t1/out.log

````text
### 9. t99 (signature 1)
### not a heading, in a fenced tail
```
ValueError: bad | value 1
````

### 2. t2 (signature 2)

no out.log

### 3. t3 (signature 1)

last step of .drypipe/t3/out.log

```text
ValueError: bad | value 2
```
"""

    def write(self, name, text):
        f = Path(TestSandboxDir(self, other_func=name).sandbox_dir, name)
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text(text)
        return f

    def test_key_file(self):
        f = self.write("keys.tsv", "# a comment\nt1\tignored column\n\n  t2  \n  # t4 commented out\nt3\n")
        self.assertEqual(KeyLists().keys(str(f)), {"t1", "t2", "t3"})

    def test_whole_analysis_file(self):
        f = self.write("failed.0-3.md", self.analysis_file)
        # t99 is in a fenced tail, it's not a task of the file
        self.assertEqual(KeyLists().keys(str(f)), {"t1", "t2", "t3"})

    def test_signatures_of_analysis_file(self):
        f = self.write("failed.0-3.md", self.analysis_file)
        self.assertEqual(KeyLists().keys(f"{f}:1"), {"t1", "t3"})
        self.assertEqual(KeyLists().keys(f"{f}:2"), {"t2"})
        self.assertEqual(KeyLists().keys(f"{f}:2, 1"), {"t1", "t2", "t3"})

    def test_invalid_signature_numbers(self):
        f = self.write("failed.0-3.md", self.analysis_file)
        for numbers in ["3", "0", "1,x", ""]:
            with self.subTest(numbers):
                with self.assertRaises(Exception):
                    KeyLists().keys(f"{f}:{numbers}")

    def test_signature_numbers(self):
        self.assertEqual(_signature_numbers("1, 3,3\n", 3), {1, 3})
        with self.assertRaisesRegex(Exception, "valid numbers are 1 to 2"):
            _signature_numbers("1,3", 2)

    def test_key_with_spaces(self):
        f = self.write("keys.tsv", "t1\nt 2\tignored column\n")
        with self.assertRaisesRegex(Exception, r"keys.tsv:2: task keys can't contain spaces, got 't 2'"):
            KeyLists().keys(str(f))

    def test_analysis_file_with_keys_column(self):
        f = self.write("failed.0-3.md", self.analysis_file.replace(
            "| # | tasks | signature |\n|---:|---:|---|\n"
            "| 1 | 2 | `ValueError: bad \\| value <n>` |\n| 2 | 1 | `KeyError: <str>` |",
            "| # | tasks | signature | keys |\n|---:|---:|---|---|\n"
            "| 1 | 2 | `ValueError: bad \\| value <n>` | t1 t3 |\n| 2 | 1 | `KeyError: <str>` | t2 |"
        ))
        self.assertEqual(KeyLists().keys(f"{f}:2"), {"t2"})

    def test_malformed_analysis_files(self):
        table = "| # | tasks | signature |\n|---:|---:|---|\n"

        for name, (old, new), error in [
            ("no table", (table, ""), "no error signatures table"),
            ("bad separator", ("|---:|---:|---|", "|---|---|---|"), r":6: .*expected \|---:\|---:\|---\|"),
            ("rows not numbered in order", ("| 2 | 1 |", "| 3 | 1 |"), r":8: .*expected \| 2 \| <task count>"),
            ("task count not a number", ("| 1 | 2 |", "| 1 | two |"), r":7: .*expected \| 1 \| <task count>"),
            ("signature not code", ("`KeyError: <str>`", "KeyError: <str>"), r":8: "),
            ("heading of the old format", ("### 2. t2 (signature 2)", "### 2. t2"), r":23: .*### <i>. <task-key>"),
            ("key with a space", ("### 2. t2 (signature 2)", "### 2. t 2 (signature 2)"), r":23: "),
        ]:
            with self.subTest(name):
                self.assertIn(old, self.analysis_file)
                f = self.write("failed.0-3.md", self.analysis_file.replace(old, new))
                for spec in [str(f), f"{f}:1"]:
                    with self.assertRaisesRegex(Exception, error):
                        KeyLists().keys(spec)

    def test_missing_file(self):
        for spec in ["no-such-keys.txt", "no-such-analysis.md", "no-such-analysis.md:1"]:
            with self.subTest(spec):
                with self.assertRaisesRegex(CliUserError, "does not exist"):
                    KeyLists().keys(spec)


class CliFuncFilterTests(BasePipelineTest):
    """
    Tests --where-func, validated with list-keys. The pipeline is dag_simple_array
    (children t01..t11 + array parent 'ap'). func_filter_even_children selects the
    even numbered children, i.e. t02, t04, t06, t08, t10.
    """

    generator = 'dry_pipe_tests.cli_tests:simple_array_pipeline'

    expected_even_children = ['t02', 't04', 't06', 't08', 't10']

    def test_run_pipeline(self):
        pass

    def _prepare(self, d):
        test_cli(
            self,
            'prepare',
            f'--pipeline-instance-dir={d.sandbox_dir}',
            f'--generator={self.generator}'
        )

    def _list_keys(self, d, *extra_args):
        return sorted(Cli.invoke_and_iterate_lines(
            'list-keys',
            f'--pipeline-instance-dir={d.sandbox_dir}',
            f'--generator={self.generator}',
            *extra_args,
            env={"DRYPIPE_SERVICE_SLEEP_SCHEDULE": self.custom_sleep_schedule()},
            test_mode=True
        ))

    def test_no_filter_lists_all_keys(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        expected_all = sorted([f"t{i:02d}" for i in range(1, 12)] + ["ap"])
        self.assertEqual(self._list_keys(d), expected_all)

    def test_func_filter_with_full_module_func(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        self.assertEqual(
            self._list_keys(d, '--where-func=dry_pipe_tests.cli_tests:func_filter_even_children()'),
            self.expected_even_children
        )

    def test_func_filter_with_bare_name_resolved_against_generator_module(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        # bare name (no ":") is looked up in the --generator module; a bare name with no
        # parens is a zero-arg factory call (equivalent to "func_filter_even_children()")
        self.assertEqual(
            self._list_keys(d, '--where-func=func_filter_even_children'),
            self.expected_even_children
        )

    def test_func_filter_combines_with_glob_filter(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        # glob keeps t01..t09, --where-func keeps even children -> intersection
        self.assertEqual(
            self._list_keys(
                d,
                '--where-key=t0*',
                '--where-func=func_filter_even_children()'
            ),
            ['t02', 't04', 't06', 't08']
        )

    def _set_state(self, d, state, key_glob):
        test_cli(
            self,
            'set-state',
            f'--pipeline-instance-dir={d.sandbox_dir}',
            f'--generator={self.generator}',
            f'--state={state}',
            f'--where-key={key_glob}'
        )

    def test_filter_not_completed_then_func_filter(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        # mark two of the even children completed, so --where-state-not=completed excludes them first
        self._set_state(d, 'completed', 't02')
        self._set_state(d, 'completed', 't04')

        # --where-state-not=completed first selects everything except t02, t04 (the completed ones),
        # then --where-func keeps only the even children among those survivors.
        # t02 and t04 are even, but were already excluded by the not-completed filter.
        self.assertEqual(
            self._list_keys(
                d,
                '--where-state-not=completed',
                '--where-func=func_filter_even_children()'
            ),
            ['t06', 't08', 't10']
        )

    def test_func_filter_with_args(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        # the factory is called once with the parsed args and returns the (key, state_name, step) filter
        self.assertEqual(
            self._list_keys(d, '--where-func=func_filter_children_above(threshold=8)'),
            ['t09', 't10', 't11']
        )


class CliArraySubmitRegenTests(BasePipelineTest):
    """
    array-submit regenerates the array parent and only the children selected by the filters.
    A sentinel field is added to every task-conf.json, the ones that still have it were not regenerated.
    """

    generator = 'dry_pipe_tests.cli_tests:simple_array_pipeline'

    def test_run_pipeline(self):
        pass

    def test_array_submit_regenerates_only_selected_children(self):
        d = TestSandboxDir(self)

        test_cli(
            self,
            'prepare',
            f'--pipeline-instance-dir={d.sandbox_dir}',
            f'--generator={self.generator}'
        )

        def task_conf_file(key):
            return Path(d.sandbox_dir, ".drypipe", key, "task-conf.json")

        all_keys = [f"t{i:02d}" for i in range(1, 12)] + ["ap"]

        def add_sentinel(key):
            task_conf = json.loads(task_conf_file(key).read_text())
            task_conf["not_regenerated"] = True
            task_conf_file(key).write_text(json.dumps(task_conf))

        for key in all_keys:
            add_sentinel(key)

        test_cli(
            self,
            '--dry-run', 'array-submit',
            f'--pipeline-instance-dir={d.sandbox_dir}',
            f'--generator={self.generator}',
            '--task-key=ap',
            '--where-key=t0[24]'
        )

        regenerated_keys = [
            key for key in all_keys
            if "not_regenerated" not in json.loads(task_conf_file(key).read_text())
        ]

        self.assertEqual(regenerated_keys, ["t02", "t04", "ap"])

    def test_array_submit_without_prepare_of_children_not_including_the_first(self):
        d = TestSandboxDir(self)

        test_cli(
            self, 'array-submit', '--yes', f'-pid={d.sandbox_dir}', f'--generator={self.generator}', '-k=ap',
            '--where-key=t0[25]', '--wait'
        )

        tasks_by_keys = Pipeline.load_from_module_func(self.generator).create_pipeline_instance(
            d.sandbox_dir, instance_log_level=self.instance_log_level()
        ).query_all_tasks_by_key()

        completed_children = sorted(
            key for key, task in tasks_by_keys.items() if key != "ap" and task.is_completed()
        )
        self.assertEqual(completed_children, ["t02", "t05"])
        self.assertFalse(Path(d.sandbox_dir, ".drypipe", "t01").exists())

    def test_array_submit_without_prepare_of_no_matching_children(self):
        d = TestSandboxDir(self)

        test_cli(
            self, 'array-submit', '--yes', f'-pid={d.sandbox_dir}', f'--generator={self.generator}', '-k=ap',
            '--where-key=no-such-key'
        )

        self.assertEqual(list(Path(d.sandbox_dir, ".drypipe", "ap").glob("array.*")), [])


class CliArraySubmitLoopTests(BasePipelineTest):
    """
    array-submit --loop, with the queue counts given by the tests instead of squeue, and fake job ids
    """

    generator = 'dry_pipe_tests.cli_tests:simple_array_pipeline'

    all_children = [f"t{i:02d}" for i in range(1, 12)]

    def test_run_pipeline(self):
        pass

    def prepare(self):
        d = TestSandboxDir(self)
        test_cli(self, 'prepare', f'--pipeline-instance-dir={d.sandbox_dir}', f'--generator={self.generator}')
        self.array_control_dir = Path(d.sandbox_dir, ".drypipe", "ap")
        self.sandbox_dir = d.sandbox_dir
        task_process = TaskProcess(self.array_control_dir.__str__(), test_mode=True)
        return task_process.create_array_task_manager()

    def run_loop(
        self, launch_loop, queue_counts, tasks_per_job=None, max_queued=10, margin=2, min_batch=3,
        before_submit=lambda: None, sleep=None
    ):
        sleeps = []
        counts = iter(queue_counts)

        def invoke_submit(submit):
            before_submit()
            submit.invoke(fake_job_id=f"{1000 + submit.array_number}")

        launch_loop.run(
            max_queued, margin, min_batch, 60, tasks_per_job,
            count_queued_jobs=lambda: next(counts),
            submits_of=lambda keys: launch_loop.array_task_manager.next_submits(set_of_task_keys=set(keys)),
            sleep=sleep or sleeps.append,
            invoke_submit=invoke_submit
        )
        return sleeps

    def array_task_manager_of_sandbox(self):
        return TaskProcess(self.array_control_dir.__str__(), test_mode=True).create_array_task_manager()

    def array_keys(self, array_n):
        return Path(self.array_control_dir, f"array.{array_n}.tsv").read_text().split()

    def loop_file(self, n, state):
        return Path(self.array_control_dir, f"loop.{n}.{state}.tsv")

    def cli(self, *args):
        test_cli(
            self, 'array-submit', f'--pipeline-instance-dir={self.sandbox_dir}', f'--generator={self.generator}',
            '--task-key=ap', *args
        )

    def test_submits_as_queue_frees_up(self):
        launch_loop = LaunchLoop.create(self.prepare(), self.all_children)

        # free slots: 0 skipped, squeue failed, 4 submitted, 1 < min-batch, 8 for the last 7 tasks
        sleeps = self.run_loop(launch_loop, [8, None, 4, 7, 0])

        self.assertEqual(sleeps, [60] * 4)
        self.assertEqual(self.array_keys(0), self.all_children[:4])
        self.assertEqual(self.array_keys(1), self.all_children[4:])
        self.assertTrue(self.loop_file(1, "complete").exists())
        self.assertEqual(
            self.loop_file(1, "complete").read_text().split("\n")[-3:],
            ["# array.0", "# array.1", ""]
        )

    def ctrl_c_during_submit(self, launch_loop, answer):
        with unittest.mock.patch("sys.stdin.isatty", return_value=True), \
                unittest.mock.patch("builtins.input", return_value=answer):
            with self.assertRaises(KeyboardInterrupt):
                self.run_loop(launch_loop, [5], before_submit=lambda: os.kill(os.getpid(), signal.SIGINT))

    def test_ctrl_c_during_submit_then_wait_stops_after_the_submit(self):
        launch_loop = LaunchLoop.create(self.prepare(), self.all_children)

        self.ctrl_c_during_submit(launch_loop, "w")

        self.assertTrue(Path(self.array_control_dir, "array.0.job.1000").exists())
        self.assertEqual(launch_loop.remaining_keys(), self.all_children[3:])

    def test_ctrl_c_during_submit_then_kill_stops_before_the_submit(self):
        launch_loop = LaunchLoop.create(self.prepare(), self.all_children)

        self.ctrl_c_during_submit(launch_loop, "k")

        self.assertFalse(Path(self.array_control_dir, "array.0.job.1000").exists())

    def test_ctrl_c_while_sleeping_stops_the_loop(self):
        launch_loop = LaunchLoop.create(self.prepare(), self.all_children)

        with self.assertRaises(KeyboardInterrupt):
            self.run_loop(launch_loop, [10], sleep=lambda secs: os.kill(os.getpid(), signal.SIGINT))

        self.assertTrue(self.loop_file(1, "running").exists())

    def test_last_batch_smaller_than_min_batch_is_submitted(self):
        launch_loop = LaunchLoop.create(self.prepare(), self.all_children[:2])

        sleeps = self.run_loop(launch_loop, [0], min_batch=5)

        self.assertEqual(sleeps, [])
        self.assertEqual(self.array_keys(0), self.all_children[:2])

    def test_packed_jobs_fill_free_slots(self):
        launch_loop = LaunchLoop.create(self.prepare(), self.all_children)

        self.run_loop(launch_loop, [6, 0], tasks_per_job=3, min_batch=1)

        self.assertEqual(self.array_keys(0), self.all_children[:6])
        self.assertEqual(self.array_keys(1), self.all_children[6:])

    def test_arrays_without_job_file_are_not_submitted(self):
        atm = self.prepare()
        launch_loop = LaunchLoop.create(atm, self.all_children)

        def write_array(array_n, keys, with_job_file):
            Path(self.array_control_dir, f"array.{array_n}.tsv").write_text("\n".join(keys) + "\n")
            if with_job_file:
                Path(self.array_control_dir, f"array.{array_n}.job.{1000 + array_n}").write_text("sbatch\n")
            with open(launch_loop.path, "a") as f:
                f.write(f"# array.{array_n}\n")

        write_array(0, ["t01", "t02"], with_job_file=True)
        # killed before sbatch accepted the array
        write_array(1, ["t03", "t04"], with_job_file=False)

        self.assertEqual(LaunchLoop.unfinished(atm).remaining_keys(), self.all_children[2:])

    def test_squeue_label_of_array(self):
        atm = self.prepare()
        self.run_loop(LaunchLoop.create(atm, self.all_children, "'--where-key=t*'"), [8, 4, 0])

        self.assertEqual(LaunchLoop.squeue_label_of_array(atm, 0), "'--where-key=t*'  (loop 1, part 1)")
        self.assertEqual(LaunchLoop.squeue_label_of_array(atm, 1), "'--where-key=t*'  (loop 1, part 2)")
        self.assertIsNone(LaunchLoop.squeue_label_of_array(atm, 2))

    def test_loop_started_by_the_cli_saves_its_selection_label(self):
        self.prepare()
        with unittest.mock.patch('dry_pipe.cli.count_queued_jobs', lambda account, timeout_secs: 0):
            self.cli('--loop', '--max-queued=10', '--margin=0', '--min-batch=1', '--where-key=t0*', '--yes')

        self.assertEqual(
            LaunchLoop.squeue_label_of_array(self.array_task_manager_of_sandbox(), 0),
            "'--where-key=t0*'  (loop 1, part 1)"
        )

    def mark_array_as_submitted(self):
        Path(self.array_control_dir, "array.0.tsv").write_text("t01\n")
        Path(self.array_control_dir, "array.0.job.1000").write_text("sbatch\n")

    def test_new_loop_without_filters_is_refused_when_the_array_was_submitted(self):
        self.prepare()
        self.mark_array_as_submitted()
        with self.assertRaisesRegex(CliUserError, "the array was already submitted, .* completed ones, .* second job"):
            self.cli('--loop', '--max-queued=10', '--yes')

    def test_new_loop_without_filters_selects_all_the_tasks_of_a_new_array(self):
        self.prepare()
        self.assertIn("Will start a loop with 11 tasks", self.dry_run_output('--max-queued=100'))

    def test_loop_without_filters_does_not_resume(self):
        LaunchLoop.create(self.prepare(), self.all_children)
        with self.assertRaisesRegex(CliUserError, "loop 1 is unfinished, resume it with loop-continue"):
            self.cli('--loop', '--max-queued=10', '--yes')

    def new_loop_with_answer(self, answer):
        err = io.StringIO()
        with unittest.mock.patch('sys.stdin', io.StringIO(answer)), contextlib.redirect_stderr(err):
            self.cli('--loop', '--max-queued=100', '--where-key=t0*')
        return err.getvalue()

    def test_new_loop_exits_by_default_when_one_is_unfinished(self):
        LaunchLoop.create(self.prepare(), self.all_children)
        self.assertIn("nothing submitted", self.new_loop_with_answer("\n"))
        self.assertTrue(self.loop_file(1, "running").exists())

    def test_new_loop_quits_the_unfinished_one(self):
        LaunchLoop.create(self.prepare(), self.all_children)
        out = self.new_loop_with_answer("q\nn\n")
        self.assertTrue(self.loop_file(1, "abandoned").exists())
        self.assertIn("Will start a loop with 9 tasks", out)

    def test_new_loop_is_refused_when_one_is_unfinished(self):
        LaunchLoop.create(self.prepare(), self.all_children)
        with self.assertRaisesRegex(CliUserError, "loop 1 is unfinished"):
            self.cli('--loop', '--max-queued=10', '--yes', '--where-key=t0*')

    def test_dry_run_starts_no_loop(self):
        self.prepare()
        test_cli(
            self, '--dry-run', 'array-submit', f'--pipeline-instance-dir={self.sandbox_dir}',
            f'--generator={self.generator}', '--task-key=ap', '--loop', '--max-queued=100', '--where-key=t0*'
        )
        self.assertEqual(list(self.array_control_dir.glob("loop.*.tsv")), [])

    def test_lock_file_is_deleted_when_the_loop_ends(self):
        self.prepare()
        self.mark_array_as_submitted()
        with self.assertRaisesRegex(CliUserError, "select the tasks of the new loop"):
            self.cli('--loop', '--max-queued=100', '--yes')
        self.assertFalse(Path(self.array_control_dir, "loop.lock").exists())

    def test_lock_on_a_deleted_lock_file_is_taken_again(self):
        self.prepare()
        lock_path = Path(self.array_control_dir, "loop.lock")
        lock = LoopLock(self.array_control_dir)
        real_lockf = fcntl.lockf
        calls = []

        def lockf(f, flags):
            """the first lock is taken on a file that its previous holder deletes"""
            real_lockf(f, flags)
            if len(calls) == 0:
                os.remove(lock_path)
            calls.append(f)

        with unittest.mock.patch("fcntl.lockf", lockf):
            lock.acquire()

        self.assertEqual(len(calls), 2)
        self.assertEqual(lock_path.stat().st_ino, os.fstat(lock.file.fileno()).st_ino)
        lock.release()
        self.assertFalse(lock_path.exists())

    def loop_command(self, command, answer="", global_args=(), args=()):
        generator_args = [] if command == 'loop-quit' else [f'--generator={self.generator}']
        err = io.StringIO()
        with unittest.mock.patch('sys.stdin', io.StringIO(answer)), contextlib.redirect_stderr(err):
            test_cli(
                self, *global_args, command, f'--pipeline-instance-dir={self.sandbox_dir}', '--task-key=ap',
                *generator_args, *args
            )
        return err.getvalue()

    def test_loop_quit(self):
        atm = self.prepare()
        LaunchLoop.create(atm, self.all_children)
        self.loop_command('loop-quit')
        self.assertTrue(self.loop_file(1, "abandoned").exists())
        self.assertIsNone(LaunchLoop.unfinished(atm))
        self.assertEqual(LaunchLoop.create(atm, self.all_children).number(), 2)

    def test_loop_commands_require_an_unfinished_loop(self):
        self.prepare()
        for command in ['loop-status', 'loop-continue', 'loop-quit']:
            with self.subTest(command), self.assertRaisesRegex(CliUserError, "array ap has no unfinished loop"):
                self.loop_command(command)

    def test_loop_continue_resumes_with_the_saved_options(self):
        launch_loop = LaunchLoop.create(self.prepare(), self.all_children)
        launch_loop.append_options(["--max-queued=50", "--margin=4"])
        out = self.loop_command('loop-continue', global_args=['--dry-run'])
        self.assertIn("Will resume loop 1, 11 tasks left, account dummy-account, --max-queued=50 --margin=4", out)

    def test_loop_status_then_quit(self):
        launch_loop = LaunchLoop.create(self.prepare(), self.all_children)
        launch_loop.append_options(["--max-queued=50"])
        out = self.loop_command('loop-status', answer="q\n")
        self.assertIn("loop 1: 11 of 11 tasks left to submit", out)
        self.assertIn("saved options: --max-queued=50", out)
        self.assertTrue(self.loop_file(1, "abandoned").exists())

    def test_loop_status_then_continue(self):
        LaunchLoop.create(self.prepare(), self.all_children)
        out = self.loop_command('loop-status', answer="c\n\n\ny\n", global_args=['--dry-run'])
        self.assertIn("Will resume loop 1, 11 tasks left", out)

    def test_loop_status_continue_not_confirmed(self):
        LaunchLoop.create(self.prepare(), self.all_children)
        out = self.loop_command('loop-status', answer="c\n--margin=4\n\nn\n")
        self.assertIn(f"drypipe loop-continue --pipeline-instance-dir={self.sandbox_dir} --task-key=ap", out)
        self.assertIn("--margin=4", out)
        self.assertNotIn("Will resume", out)
        self.assertTrue(self.loop_file(1, "running").exists())

    def test_loop_status_then_continue_with_overriding_options(self):
        launch_loop = LaunchLoop.create(self.prepare(), self.all_children)
        launch_loop.append_options(["--max-queued=50", "--min-batch=5", "--sbatch-options=--mem=1G --time=1:00"])
        out = self.loop_command(
            'loop-status', answer="c\n--margin=4 --min-batch 7\n--time=2:00 --cpus-per-task=2\ny\n", global_args=['--dry-run']
        )
        self.assertIn("--min-batch  (saved: 5)", out)
        self.assertIn("saved sbatch options: --mem=1G --time=1:00", out)
        self.assertIn("--max-queued=50 --margin=4 --min-batch=7", out)
        self.assertIn("'--sbatch-options=--mem=1G --time=2:00 --cpus-per-task=2'", out)

    def test_loop_status_asks_again_until_the_options_are_valid(self):
        LaunchLoop.create(self.prepare(), self.all_children)
        out = self.loop_command(
            'loop-status', answer="c\n--where-key=t0*\n--margin=x\n--margin\n--margin=4\n--time\n--time=2:00\ny\n",
            global_args=['--dry-run']
        )
        self.assertIn("--where-key can't be overridden", out)
        self.assertIn("invalid value for --margin: x", out)
        self.assertIn("--margin has no value", out)
        self.assertIn("not NAME=VALUE: --time", out)
        self.assertIn("--margin=4 --min-batch=100", out)
        self.assertIn("saved in the loop file: --margin=4 --sbatch-options=--time=2:00", out)

    def test_loop_status_does_nothing_by_default(self):
        LaunchLoop.create(self.prepare(), self.all_children)
        out = self.loop_command('loop-status', answer="\n")
        self.assertNotIn("Will resume", out)
        self.assertTrue(self.loop_file(1, "running").exists())

    def test_max_queued_defaults_to_1000(self):
        self.prepare()
        self.assertIn("--max-queued=1000 --margin=10 --min-batch=100", self.dry_run_output('--where-key=t0*'))

    def test_loop_that_could_never_submit_is_refused(self):
        self.prepare()
        with self.assertRaisesRegex(CliUsageError, "the loop could never submit"):
            self.cli('--loop', '--max-queued=10', '--margin=8', '--min-batch=3', '--yes', '--where-key=t0*')

    def dry_run_output(self, *args):
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            test_cli(
                self, '--dry-run', 'array-submit', f'--pipeline-instance-dir={self.sandbox_dir}',
                f'--generator={self.generator}', '--task-key=ap', '--loop', *args
            )
        return err.getvalue()

    def test_max_queued_account_replaces_the_sbatch_account(self):
        self.prepare()
        self.assertIn("account dummy-account,", self.dry_run_output('--max-queued=100', '--where-key=t0*'))
        self.assertIn(
            "account dummy-account_cpu,",
            self.dry_run_output('--max-queued=100', '--where-key=t0*', '--max-queued-account=dummy-account_cpu')
        )

    def test_resume_uses_the_last_saved_options_unless_given_again(self):
        launch_loop = LaunchLoop.create(self.prepare(), self.all_children)
        launch_loop.append_options(["--max-queued=50", "--margin=4", "--sbatch-options=--mem=1G --time=1:00"])
        launch_loop.append_options(["--max-queued=100", "--margin=5", "--sbatch-options=--mem=1G --time=1:00"])

        out = self.loop_command('loop-continue', global_args=['--dry-run'], args=['--margin=7', '--sbatch-options=--time=2:00'])

        self.assertIn("--max-queued=100 --margin=7 --min-batch=10", out)
        self.assertIn("options saved in the loop file: --max-queued=100 --margin=7 '--sbatch-options=--mem=1G --time=2:00'", out)
        self.assertEqual(launch_loop.remaining_keys(), self.all_children)

    def test_resume_uses_the_saved_env(self):
        launch_loop = LaunchLoop.create(self.prepare(), self.all_children)
        launch_loop.append_options(["--max-queued=50", "--env=JVM_MEM=12g JVM_STACK=8m"])

        self.assertIn(
            "options saved in the loop file: --max-queued=50 '--env=JVM_MEM=12g JVM_STACK=8m'",
            self.loop_command('loop-continue', global_args=['--dry-run'])
        )

    def test_account_of_sbatch_options(self):
        self.assertEqual(account_of_sbatch_options(["--account=a1", "--time=1:00", "-A", "a2"]), "a2")
        self.assertEqual(account_of_sbatch_options(["--account", "a1", "--time=1:00"]), "a1")
        self.assertIsNone(account_of_sbatch_options(["--time=1:00"]))

    def test_loop_options_require_loop(self):
        self.prepare()
        with self.assertRaisesRegex(CliUsageError, "--max-queued-account, --min-batch only apply with --loop"):
            self.cli('--max-queued-account=a_cpu', '--min-batch=3', '--where-key=t0*')

    def test_running_loop_is_refused(self):
        self.prepare()
        lock_file = Path(self.array_control_dir, "loop.lock")
        holder = subprocess.Popen(
            [
                sys.executable, "-c",
                "import fcntl, sys, time\n"
                f"f = open('{lock_file}', 'a+')\n"
                "fcntl.lockf(f, fcntl.LOCK_EX)\n"
                "f.write('otherhost\\t41237\\tsomeone\\t2026-10-24 09:12')\n"
                "f.flush()\n"
                "print('locked', flush=True)\n"
                "time.sleep(30)\n"
            ],
            stdout=subprocess.PIPE, text=True
        )
        try:
            holder.stdout.readline()
            with self.assertRaisesRegex(CliUserError, "pid 41237 on otherhost .*\n.*ssh otherhost kill 41237"):
                self.cli('--loop', '--max-queued=10', '--yes', '--where-key=t0*')
            LaunchLoop.create(self.array_task_manager_of_sandbox(), self.all_children)
            status = self.loop_command('loop-status', answer="q\n")
            self.assertIn("ssh otherhost kill 41237", status)
            self.assertNotIn("quit or continue", status)
            with self.assertRaisesRegex(CliUserError, "ssh otherhost kill 41237"):
                self.loop_command('loop-quit')
        finally:
            holder.kill()
            holder.wait()
            holder.stdout.close()


def dag_that_fails(dsl):
    raise Exception("dag_that_fails always fails")
    yield


def pipeline_that_fails():
    return DryPipe.create_pipeline(dag_that_fails)


def dag_that_fails_after_first_task(dsl):
    yield dsl.task(key="t1").calls("""
        #!/usr/bin/env bash
        echo t1
    """)()
    raise Exception("dag_that_fails_after_first_task fails after t1")


def pipeline_that_fails_after_first_task():
    return DryPipe.create_pipeline(dag_that_fails_after_first_task)


class CliStatusDbTests(BasePipelineTest):

    generator = 'dry_pipe_tests.cli_tests:simple_array_pipeline'

    def test_run_pipeline(self):
        pass

    def _status_db(self, d, *extra_args, generator=None):
        test_cli(
            self,
            'status-db',
            f'--pipeline-instance-dir={d.sandbox_dir}',
            f'--generator={generator or self.generator}',
            *extra_args
        )

    def _query(self, d, sql):
        with sqlite3.connect(Path(d.sandbox_dir, ".drypipe", "status.db")) as conn:
            rows = conn.execute(sql).fetchall()
        conn.close()
        return rows

    def test_status_db_with_filter(self):
        d = TestSandboxDir(self)
        test_cli(self, 'prepare', f'--pipeline-instance-dir={d.sandbox_dir}', f'--generator={self.generator}')

        Path(d.sandbox_dir, ".drypipe", "t01", "out.log").write_text("t01 says hi\n")

        self._status_db(d, '--where-key=t0*', '--instance-name=z')
        # a second invocation overwrites the db, it doesn't append
        self._status_db(d, '--where-key=t0*', '--instance-name=z')

        self.assertEqual(self._query(d, "select * from instance_status"), [("z", "ok", None)])

        task_rows = self._query(d, "select * from task_status order by key")
        self.assertEqual([row[1] for row in task_rows], [f"t0{i}" for i in range(1, 10)])
        self.assertEqual(task_rows[0], ("z", "t01", "waiting", None, None, "t01 says hi\n", "<no error line> last: <key> says hi"))
        # t02 never ran, it has no logs
        self.assertEqual(task_rows[1], ("z", "t02", "waiting", None, None, None, "<no out.log>"))

    def test_status_db_log_signature(self):
        d = TestSandboxDir(self)
        test_cli(self, 'prepare', f'--pipeline-instance-dir={d.sandbox_dir}', f'--generator={self.generator}')

        Path(d.sandbox_dir, ".drypipe", "t01", "out.log").write_text("t01 starts\nKeyError: 'x' at row 3\n")

        def signatures():
            return self._query(d, "select key, log_signature from task_status order by key")

        self._status_db(d, '--where-key=t0[12]')
        self.assertEqual(signatures(), [("t01", "KeyError: <str> at row <n>"), ("t02", "<no out.log>")])

        self._status_db(d, '--where-key=t01', '--log-classifier=log_classifier_merging_lookup_errors')
        self.assertEqual(signatures(), [("t01", "lookup error")])

        test_cli(
            self, 'status-db', f'--pipeline-instance-dir={d.sandbox_dir}', f'--generator={self.generator}', '--where-key=t01',
            env={"DRYPIPE_LOG_CLASSIFIER": "log_classifier_merging_lookup_errors"}
        )
        self.assertEqual(signatures(), [("t01", "lookup error")])

        self._status_db(d, '--tsv', '--where-key=t01')
        [row] = self._import_tsv(
            d, "task_status",
            "create table task_status (instance_name text, key text, state text, step int, drypipe_log text, out_log text, log_signature text)"
        )
        self.assertEqual(row[-1], "KeyError: <str> at row <n>")

    def test_status_db_lean(self):
        d = TestSandboxDir(self)
        test_cli(self, 'prepare', f'--pipeline-instance-dir={d.sandbox_dir}', f'--generator={self.generator}')
        test_cli(
            self, 'set-state', f'--pipeline-instance-dir={d.sandbox_dir}', f'--generator={self.generator}',
            '--state=completed', '--where-key=t02'
        )

        # 60 lines of 200 chars span more than one of the 8192 bytes blocks read from the end
        last_step = ["================ t01: step-2.sh ====================\r\n"] + [f"{i:03d} {'x' * 195}\r\n" for i in range(60)]
        Path(d.sandbox_dir, ".drypipe", "t01", "out.log").write_text(
            "================ t01: step-1.sh ====================\r\nError: in step 1\r\n" + "".join(last_step), newline=""
        )
        # no step start, fewer than 100 lines, and no newline at the end
        Path(d.sandbox_dir, ".drypipe", "t01", "drypipe.log").write_text("a\nb\nc")

        Path(d.sandbox_dir, ".drypipe", "t02", "out.log").write_text("t02 log")

        self._status_db(d, '--lean', '--where-key=t0[123]')

        task_rows = self._query(d, "select key, state, drypipe_log, out_log from task_status order by key")
        self.assertEqual([(key, state) for key, state, _, _ in task_rows], [("t01", "waiting"), ("t02", "completed"), ("t03", "waiting")])
        _, _, drypipe_log, out_log = task_rows[0]
        self.assertEqual(out_log, "".join(last_step))
        # the error of a previous step is not in the last step
        [(signature,)] = self._query(d, "select log_signature from task_status where key = 't01'")
        self.assertTrue(signature.startswith("<no error line> last: <n> xxx"))
        self.assertEqual(drypipe_log, "a\nb\nc")
        # --lean drops the logs of completed tasks, they are not read for the signature either
        self.assertEqual(task_rows[1][2:], (None, None))
        self.assertEqual(
            self._query(d, "select log_signature from task_status where key = 't02'"), [("<no out.log>",)]
        )

        # without --lean, completed tasks keep their logs
        self._status_db(d, '--where-key=t02')
        self.assertEqual(self._query(d, "select out_log from task_status"), [("t02 log",)])

        # a classifier can be lean without --lean
        self._status_db(d, '--where-key=t0[12]', '--log-classifier=always_lean_classifier')
        self.assertEqual(
            self._query(d, "select key, drypipe_log, out_log from task_status order by key"),
            [("t01", "a\nb\nc", "".join(last_step)), ("t02", None, None)]
        )

    def test_status_db_missing_drypipe(self):
        d = TestSandboxDir(self)
        Path(d.sandbox_dir).mkdir(parents=True, exist_ok=True)

        self._status_db(d)

        self.assertEqual(
            self._query(d, "select * from instance_status"),
            [(os.path.basename(d.sandbox_dir), "missing .drypipe", None)]
        )
        self.assertEqual(self._query(d, "select * from task_status"), [])

    def test_status_db_digest_failed(self):
        d = TestSandboxDir(self)
        Path(d.sandbox_dir, ".drypipe").mkdir(parents=True, exist_ok=True)

        self._status_db(d, generator='dry_pipe_tests.cli_tests:pipeline_that_fails')

        [(_, state, error)] = self._query(d, "select * from instance_status")
        self.assertEqual(state, "digest failed")
        self.assertIn("dag_that_fails always fails", error)
        self.assertEqual(self._query(d, "select * from task_status"), [])

    def _import_tsv(self, d, table, create_table_sql):
        db_file = Path(d.sandbox_dir, "aggregate.db")
        db_file.unlink(missing_ok=True)
        with sqlite3.connect(db_file) as conn:
            conn.execute(create_table_sql)
        conn.close()

        subprocess.run(
            ["sqlite3", db_file, ".mode tabs", f".import {Path(d.sandbox_dir, '.drypipe', f'{table}.tsv')} {table}"],
            check=True
        )

        with sqlite3.connect(db_file) as conn:
            rows = conn.execute(f"select * from {table}").fetchall()
        conn.close()
        return rows

    def test_status_db_digest_failed_after_first_task_has_no_task_rows(self):
        d = TestSandboxDir(self)
        Path(d.sandbox_dir, ".drypipe").mkdir(parents=True, exist_ok=True)
        generator = 'dry_pipe_tests.cli_tests:pipeline_that_fails_after_first_task'

        self._status_db(d, generator=generator)

        [(_, state, error)] = self._query(d, "select * from instance_status")
        self.assertEqual(state, "digest failed")
        self.assertIn("fails after t1", error)
        self.assertEqual(self._query(d, "select * from task_status"), [])

        self._status_db(d, '--tsv', generator=generator)

        self.assertEqual(Path(d.sandbox_dir, ".drypipe", "task_status.tsv").read_text(), "")
        self.assertIn("digest failed", Path(d.sandbox_dir, ".drypipe", "instance_status.tsv").read_text())

    def test_status_db_tsv_stack_dump_imports_in_sqlite(self):
        d = TestSandboxDir(self)
        Path(d.sandbox_dir, ".drypipe").mkdir(parents=True, exist_ok=True)

        self._status_db(d, '--tsv', generator='dry_pipe_tests.cli_tests:pipeline_that_fails')

        # the stack dump in the error column has newlines, it must survive the bulk import as a single row
        [(_, state, error)] = self._import_tsv(
            d, "instance_status", "create table instance_status (instance_name text, state text, error text)"
        )

        self.assertEqual(state, "digest failed")
        self.assertIn("dag_that_fails always fails", error)

    def test_status_db_tsv_logs_import_in_sqlite(self):
        d = TestSandboxDir(self)
        test_cli(self, 'prepare', f'--pipeline-instance-dir={d.sandbox_dir}', f'--generator={self.generator}')

        nasty_log = 'tab\there\nnew line\r\ncrlf "quoted" "starts quoted\\back slash\n'
        Path(d.sandbox_dir, ".drypipe", "t01", "out.log").write_text(nasty_log, newline="")
        Path(d.sandbox_dir, ".drypipe", "t01", "drypipe.log").write_bytes(b"before nul\x00after nul")

        self._status_db(d, '--tsv', '--where-key=t01')

        [(_, key, state, _, drypipe_log, out_log, _)] = self._import_tsv(
            d, "task_status",
            "create table task_status (instance_name text, key text, state text, step int, drypipe_log text, out_log text, log_signature text)"
        )

        self.assertEqual((key, state), ("t01", "waiting"))
        self.assertEqual(out_log, nasty_log)
        # the sqlite3 shell's .import would truncate at NUL, it is replaced
        self.assertEqual(drypipe_log, "before nul\ufffdafter nul")


    def test_status_db_empty_aggregates_tsvs(self):
        d = TestSandboxDir(self)
        Path(d.sandbox_dir).mkdir(parents=True, exist_ok=True)

        db_file = Path(d.sandbox_dir, "aggregate.db")

        # no --pipeline-instance-dir nor --generator: --empty-db only creates the schema
        test_cli(self, 'status-db', f'--empty-db={db_file}')

        def query(sql):
            with sqlite3.connect(db_file) as conn:
                rows = conn.execute(sql).fetchall()
            conn.close()
            return rows

        self.assertEqual(query("select * from task_status"), [])
        self.assertEqual(query("select * from instance_status"), [])

        for name in ["i1", "i2"]:
            pid = Path(d.sandbox_dir, name)
            test_cli(self, 'prepare', f'--pipeline-instance-dir={pid}', f'--generator={self.generator}')
            test_cli(
                self, 'status-db', f'--pipeline-instance-dir={pid}', f'--generator={self.generator}',
                '--tsv', '--where-key=t01'
            )
            for table in ["task_status", "task_step_metrics", "instance_status"]:
                subprocess.run(
                    ["sqlite3", db_file, ".mode tabs", f".import {pid.joinpath('.drypipe', f'{table}.tsv')} {table}"],
                    check=True
                )

        self.assertEqual(
            query("select instance_name, key from task_status order by instance_name"),
            [("i1", "t01"), ("i2", "t01")]
        )
        self.assertEqual(
            query("select instance_name, state from instance_status order by instance_name"),
            [("i1", "ok"), ("i2", "ok")]
        )


# ---------------------------------------------------------------------------
# --sbatch-options override tests
#
# The original sbatch options are defined in the pipeline definition (via
# task_conf.sbatch_options). The --sbatch-options cli option produces an
# "overrider" function (Cli.sbatch_options_overrider_func_if_option_exists),
# and this function is threaded into:
#   - TaskProcess.sbatch_cmd_lines(overrider)          (plain slurm task)
#   - ArrayTaskManager.next_submits(sbatch_option_overrider=overrider)  (slurm array)
#
# Overriding semantics: options with the same name are replaced, new options
# are added, and options only present in the original are kept untouched.
# ---------------------------------------------------------------------------

# original sbatch options, defined in the pipeline definition below
SBATCH_OVERRIDE_ORIGINAL_OPTIONS = ["--mem=10G", "--cpus-per-task=4", "--time=1:00:00"]


def _sbatch_override_task_conf():
    return TaskConf(
        executer_type="slurm",
        slurm_account="acct",
        sbatch_options=list(SBATCH_OVERRIDE_ORIGINAL_OPTIONS)
    )


def dag_sbatch_override(dsl):
    # a plain (non array) slurm task, exercised by TaskProcess.sbatch_cmd_lines()
    yield dsl.task(
        key="solo",
        task_conf=_sbatch_override_task_conf()
    ).calls("""
        #!/usr/bin/env bash
        echo solo
    """)()

    # env of a task, exercised with --env overrides
    yield dsl.task(
        key="jvm",
        task_conf=TaskConf(
            executer_type="slurm",
            extra_env={"JVM_MEM": "8g", "JAVA_OPTS": "-Xmx${JVM_MEM}"},
            command_before_task="export JVM_STACK=1m"
        )
    ).inputs(
        JVM_THREADS="2"
    ).calls("""
        #!/usr/bin/env bash
        echo jvm
    """)()

    # slurm array children, exercised by ArrayTaskManager.next_submits()
    for i in [1, 2, 3]:
        yield dsl.task(
            key=f"c{i}",
            is_slurm_array_child=True,
            task_conf=TaskConf(executer_type="slurm")
        ).calls("""
            #!/usr/bin/env bash
            echo child
        """)()

    for match in dsl.query_all_or_nothing("c*", state="ready"):
        yield dsl.task(
            key="ap",
            task_conf=_sbatch_override_task_conf()
        ).slurm_array_parent(
            children_tasks=match.tasks
        )()


def sbatch_override_pipeline():
    return DryPipe.create_pipeline(dag_sbatch_override)


class CliSbatchOptionsOverrideTests(BasePipelineTest):
    """
    Validates that a --sbatch-options cli option correctly overrides the sbatch
    options declared in the pipeline definition (task_conf), both for a plain
    slurm task (TaskProcess.sbatch_cmd_lines) and for a slurm array
    (ArrayTaskManager.next_submits).
    """

    generator = 'dry_pipe_tests.cli_tests:sbatch_override_pipeline'

    # this class does not run a pipeline, it only inspects generated commands
    def test_run_pipeline(self):
        pass

    def _prepare(self, d):
        test_cli(
            self,
            'prepare',
            f'--pipeline-instance-dir={d.sandbox_dir}',
            f'--generator={self.generator}'
        )

    def _cli_with_sbatch_options(self, d, command, task_key, sbatch_options=None):
        args = [
            self,
            command,
            f'--pipeline-instance-dir={d.sandbox_dir}',
            f'--generator={self.generator}',
            f'--task-key={task_key}',
        ]
        if sbatch_options is not None:
            args.append(f'--sbatch-options={sbatch_options}')

        c = create_cli(*args)
        c.parse_args()
        return c

    def _solo_sbatch_options(self, d, sbatch_options=None):
        """the sbatch options portion of the sbatch command for the plain 'solo' task"""
        c = self._cli_with_sbatch_options(d, 'sbatch-gen', 'solo', sbatch_options)

        task_process = TaskProcess(
            Path(d.sandbox_dir, ".drypipe", "solo").__str__(), no_logger=True
        )

        overrider = c.sbatch_options_overrider_func_if_option_exists()
        return list(task_process.sbatch_cmd_lines(overrider))

    def _array_sbatch_options(self, d, sbatch_options=None):
        """the sbatch command of the single submit produced for the 'ap' slurm array"""
        c = self._cli_with_sbatch_options(d, 'array-submit', 'ap', sbatch_options)

        task_process = TaskProcess(
            Path(d.sandbox_dir, ".drypipe", "ap").__str__(), no_logger=True
        )
        self.assertTrue(task_process.is_slurm_array_parent())

        atm = task_process.create_array_task_manager()

        overrider = c.sbatch_options_overrider_func_if_option_exists()
        submits = list(atm.next_submits(sbatch_option_overrider=overrider))
        self.assertEqual(len(submits), 1)
        return submits[0].sbatch_command

    # ---- plain slurm task : TaskProcess.sbatch_cmd_lines ------------------

    def test_solo_no_override_keeps_original_options(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        cmd = self._solo_sbatch_options(d)

        # with no --sbatch-options, the original options are emitted verbatim
        for o in SBATCH_OVERRIDE_ORIGINAL_OPTIONS:
            self.assertIn(o, cmd)

    def test_solo_override_replaces_same_name_and_adds_new(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        cmd = self._solo_sbatch_options(d, sbatch_options="--mem=20G --partition=gpu")

        # --mem is replaced (same name)
        self.assertIn("--mem=20G", cmd)
        self.assertNotIn("--mem=10G", cmd)
        # --partition is added (new name)
        self.assertIn("--partition=gpu", cmd)
        # untouched original options are kept
        self.assertIn("--cpus-per-task=4", cmd)
        self.assertIn("--time=1:00:00", cmd)

    def test_solo_override_only_adds_new_options(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        cmd = self._solo_sbatch_options(d, sbatch_options="--gpus-per-node=2")

        # no name collision : every original option is kept, the new one is added
        for o in SBATCH_OVERRIDE_ORIGINAL_OPTIONS:
            self.assertIn(o, cmd)
        self.assertIn("--gpus-per-node=2", cmd)

    def test_solo_override_replaces_all_original_options(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        cmd = self._solo_sbatch_options(
            d, sbatch_options="--mem=99G --cpus-per-task=8 --time=2:00:00"
        )

        # every option has the same name as an original : all are replaced,
        # none of the original values survive
        self.assertIn("--mem=99G", cmd)
        self.assertIn("--cpus-per-task=8", cmd)
        self.assertIn("--time=2:00:00", cmd)
        for o in SBATCH_OVERRIDE_ORIGINAL_OPTIONS:
            self.assertNotIn(o, cmd)

    def test_solo_override_with_surrounding_whitespace(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        # leading/trailing spaces around the option string must not create empty
        # tokens (the overrider strips before splitting on spaces)
        cmd = self._solo_sbatch_options(d, sbatch_options="  --mem=20G  ")

        self.assertIn("--mem=20G", cmd)
        self.assertNotIn("--mem=10G", cmd)
        self.assertIn("--cpus-per-task=4", cmd)
        self.assertIn("--time=1:00:00", cmd)

    # ---- slurm array : ArrayTaskManager.next_submits ----------------------

    def test_array_no_override_keeps_original_options(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        cmd = self._array_sbatch_options(d)

        for o in SBATCH_OVERRIDE_ORIGINAL_OPTIONS:
            self.assertIn(o, cmd)

    def test_array_override_replaces_same_name_and_adds_new(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        cmd = self._array_sbatch_options(d, sbatch_options="--mem=20G --partition=gpu")

        # --mem replaced
        self.assertIn("--mem=20G", cmd)
        self.assertNotIn("--mem=10G", cmd)
        # --partition added
        self.assertIn("--partition=gpu", cmd)
        # untouched originals kept
        self.assertIn("--cpus-per-task=4", cmd)
        self.assertIn("--time=1:00:00", cmd)

    def test_array_override_replaces_all_original_options(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        cmd = self._array_sbatch_options(
            d, sbatch_options="--mem=99G --cpus-per-task=8 --time=2:00:00"
        )

        self.assertIn("--mem=99G", cmd)
        self.assertIn("--cpus-per-task=8", cmd)
        self.assertIn("--time=2:00:00", cmd)
        for o in SBATCH_OVERRIDE_ORIGINAL_OPTIONS:
            self.assertNotIn(o, cmd)

    # ---- '# --sbatch-options=...' line of a --where-key key list ---------

    def _array_submit_dry_run(self, d, keys_text, *args):
        """stdout and stderr of a dry run array-submit of the keys of a key list"""
        keys_file = Path(d.sandbox_dir, "keys.tsv")
        keys_file.write_text(keys_text)
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            test_cli(
                self, '--dry-run', 'array-submit', f'--pipeline-instance-dir={d.sandbox_dir}',
                f'--generator={self.generator}', '--task-key=ap', f'--where-key=@{keys_file}', *args
            )
        return out.getvalue()

    def test_array_sbatch_options_of_key_list(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        output = self._array_submit_dry_run(d, "#  --sbatch-options='--mem=20G --partition=gpu'\nc1\nc2\n")
        [sbatch_command] = [line for line in output.splitlines() if "inhibited command: sbatch" in line]

        self.assertIn("--mem=20G", sbatch_command)
        self.assertIn("--partition=gpu", sbatch_command)
        self.assertNotIn("--mem=10G", sbatch_command)
        self.assertIn("--cpus-per-task=4", sbatch_command)

    def test_array_sbatch_options_of_key_list_and_of_command_line(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        with self.assertRaises(CliUsageError):
            self._array_submit_dry_run(d, "# --sbatch-options=--mem=20G\nc1\n", '--sbatch-options=--mem=30G')

    def test_stop_after_step_of_key_list(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        output = self._array_submit_dry_run(d, "# --stop-after-step=0\nc1\nc2\n")
        [sbatch_command] = [line for line in output.splitlines() if "inhibited command: sbatch" in line]

        self.assertIn("DRYPIPE_STOP_AFTER_STEP=0", sbatch_command)
        self.assertIn("--stop-after-step  step <= 0", output)

    def test_stop_after_step_of_key_list_and_of_command_line(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        with self.assertRaises(CliUsageError):
            self._array_submit_dry_run(d, "# --stop-after-step=0\nc1\n", '--stop-after-step=1')

    def test_stop_after_step_of_key_list_is_an_integer(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        with self.assertRaises(CliUsageError):
            self._array_submit_dry_run(d, "# --stop-after-step=zero\nc1\n")

    def test_log_metrics_every_of_key_list(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        cmd = self._array_submit_dry_run_command(d, "# --log-metrics-every=5m\nc1\nc2\n")

        self.assertIn("DRYPIPE_LOG_METRICS_EVERY=5m", self.exported_vars(cmd))

    def test_log_metrics_every_of_key_list_and_of_command_line(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        with self.assertRaises(CliUsageError):
            self._array_submit_dry_run(d, "# --log-metrics-every=5m\nc1\n", '--log-metrics-every=10m')

    def test_log_metrics_every_of_key_list_is_a_duration(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        with self.assertRaises(CliUsageError):
            self._array_submit_dry_run(d, "# --log-metrics-every=often\nc1\n")

    def test_metrics_options_of_command_line_are_exported(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        cmd = self._array_submit_dry_run_command(d, "c1\n", '--log-metrics-every=90s', '--metrics-in-out-log')

        self.assertIn("DRYPIPE_LOG_METRICS_EVERY=90s", self.exported_vars(cmd))
        self.assertIn("DRYPIPE_METRICS_IN_OUT_LOG=True", self.exported_vars(cmd))

    def test_metrics_options_not_given_are_not_exported(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        exported = self.exported_vars(self._array_submit_dry_run_command(d, "c1\n"))

        self.assertFalse(any(v.startswith("DRYPIPE_LOG_METRICS_EVERY=") for v in exported))
        self.assertFalse(any(v.startswith("DRYPIPE_METRICS_IN_OUT_LOG=") for v in exported))

    def test_invalid_log_metrics_every_of_command_line(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        with self.assertRaises(SystemExit):
            self._sbatch_gen(d, '--log-metrics-every=often')

    def test_tasks_per_job_of_key_list(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        cmd = self._array_submit_dry_run_command(d, "# --tasks-per-job=2\nc1\nc2\n")

        self.assertIn("DRYPIPE_TASKS_PER_JOB=2", self.exported_vars(cmd))
        self.assertIn("--time=02:00:00", cmd)

    def test_tasks_per_job_of_key_list_and_of_command_line(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        with self.assertRaises(CliUsageError):
            self._array_submit_dry_run(d, "# --tasks-per-job=2\nc1\n", '--tasks-per-job=3')

    # ---- --env ------------------------------------------------------------

    def exported_vars(self, sbatch_command):
        [export] = [o for o in sbatch_command if o.startswith("--export=")]
        return export[len("--export="):].split(",")

    def _sbatch_gen(self, d, *args):
        c = create_cli(
            self, 'sbatch-gen', f'--pipeline-instance-dir={d.sandbox_dir}', f'--generator={self.generator}',
            '--task-key=solo', *args
        )
        c.output = io.StringIO()
        c.invoke()
        return shlex.split(c.output.getvalue())

    def _array_submit_dry_run_command(self, d, keys_text, *args):
        output = self._array_submit_dry_run(d, keys_text, *args)
        [sbatch_command] = [line for line in output.splitlines() if "inhibited command: sbatch" in line]
        return shlex.split(sbatch_command.partition("inhibited command: ")[2])

    def test_solo_env_is_exported(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        cmd = self._sbatch_gen(d, "--env=JVM_MEM=12g JAVA_OPTS='-Xmx1g -Xss4m'", '--sbatch-options=--mem=20G')

        exported = self.exported_vars(cmd)
        self.assertIn("DRYPIPE_ENV_OVERRIDES=JVM_MEM=12g|JAVA_OPTS=-Xmx1g -Xss4m", exported)
        self.assertTrue(any(v.startswith("DRYPIPE_TASK_CONTROL_DIR=") for v in exported))
        self.assertIn("--mem=20G", cmd)

    def test_no_env_no_overrides(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        self.assertFalse(any(v.startswith("DRYPIPE_ENV_OVERRIDES") for v in self.exported_vars(self._sbatch_gen(d))))

    def test_array_env_is_exported(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        cmd = self._array_submit_dry_run_command(d, "c1\nc2\n", '--env=JVM_MEM=12g')

        exported = self.exported_vars(cmd)
        self.assertIn("DRYPIPE_ENV_OVERRIDES=JVM_MEM=12g", exported)
        self.assertTrue(any(v.startswith("DRYPIPE_TASK_KEY_FILE_BASENAME=") for v in exported))

    def test_env_of_key_list(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        cmd = self._array_submit_dry_run_command(
            d, "# --sbatch-options=--mem=20G\n# --env='JVM_MEM=12g JVM_STACK=8m'\nc1\nc2\n"
        )

        self.assertIn("DRYPIPE_ENV_OVERRIDES=JVM_MEM=12g|JVM_STACK=8m", self.exported_vars(cmd))
        self.assertIn("--mem=20G", cmd)

    def test_env_of_key_list_and_of_command_line(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        with self.assertRaises(CliUsageError):
            self._array_submit_dry_run(d, "# --env=JVM_MEM=12g\nc1\n", '--env=JVM_MEM=16g')

    def test_invalid_env(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        for env in ["JVM_MEM", "1X=2", "--mem=2G", "X=a,b", "X=a|b", "X='a"]:
            with self.subTest(env=env), self.assertRaises(CliUsageError):
                self._sbatch_gen(d, f"--env={env}")

    def _jvm_task_process(self, d, env_overrides):
        job_env = {"DRYPIPE_ENV_OVERRIDES": env_overrides}
        with unittest.mock.patch.dict(os.environ, job_env):
            return TaskProcess(Path(d.sandbox_dir, ".drypipe", "jvm").__str__(), no_logger=True)

    def test_env_overrides_extra_env_and_is_seen_by_its_expansion(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        env = self._jvm_task_process(d, "JVM_MEM=12g").env

        self.assertEqual(env["JVM_MEM"], "12g")
        self.assertEqual(env["JAVA_OPTS"], "-Xmx12g")

    def test_extra_env_without_overrides(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        env = self._jvm_task_process(d, "").env

        self.assertEqual(env["JVM_MEM"], "8g")
        self.assertEqual(env["JAVA_OPTS"], "-Xmx8g")
        self.assertEqual(env["JVM_THREADS"], "2")

    def test_env_overrides_inputs(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        self.assertEqual(self._jvm_task_process(d, "JVM_THREADS=8").env["JVM_THREADS"], "8")

    def test_env_overrides_the_env_of_command_before_task(self):
        d = TestSandboxDir(self)
        self._prepare(d)

        task_process = self._jvm_task_process(d, "JVM_STACK=8m")
        task_process.exec_cmd_before_launch_if_applies()

        self.assertEqual(task_process.env["JVM_STACK"], "8m")


class HasSelectionTests(unittest.TestCase):

    def has_selection(self, *selection_args):
        pid = TestSandboxDir(self).sandbox_dir
        return Cli(['list-keys', f'--pipeline-instance-dir={pid}', '--generator=not:used', *selection_args]).has_selection()

    def test_no_selection(self):
        self.assertFalse(self.has_selection())
        self.assertFalse(self.has_selection('--no-mask', '--explain-off'))

    def test_every_selection_option_counts(self):
        for selection_arg in [
            '--where=step > 0', '--where-key=t*', '--where-key-not=t*', '--where-state=failed',
            '--where-state-not=completed', '--where-step=1', '--where-step-not=1', '--where-func=m:f()', '--limit=3'
        ]:
            with self.subTest(selection_arg):
                self.assertTrue(self.has_selection(selection_arg))


class ArraySummarySubmitFiltersTests(unittest.TestCase):

    def filters(self, *job_file_lines):
        job_file = Path(TestSandboxDir(self).sandbox_dir, "array.0.job.123")
        job_file.parent.mkdir(parents=True, exist_ok=True)
        job_file.write_text("".join(f"{line}\n" for line in job_file_lines))
        return Cli([], parse_args=False)._filters_of_submit(job_file)

    def test_filters_of_submit(self):
        self.assertEqual(
            self.filters(
                "sbatch --array=0-2",
                "/bin/drypipe array-submit -pid=/p -k=ap --where-key=t0* --where-state failed "
                "'--where=step > 1' '--sbatch-options=--mem=2G' --limit 10"
            ),
            "'--where-key=t0*' --where-state=failed '--where=step > 1' --limit=10"
        )

    def test_key_lists(self):
        self.assertEqual(
            self.filters(
                "sbatch --array=0-2",
                "/bin/drypipe array-submit -pid=/p -k=ap --where-key=@f1/failed.2-887.md:2,@keys.txt"
            ),
            "--where-key=@f1/failed.2-887.md:2,@keys.txt"
        )

    def test_filters_of_a_submit_with_former_options(self):
        self.assertEqual(
            self.filters(
                "sbatch --array=0-2",
                "/bin/drypipe array-submit -pid=/p -k=ap --filter=t0* --filter-failed '--py-filter=lambda k, s, st: True' '--sbatch-options=--mem=2G'"
            ),
            "'--filter=t0*' --filter-failed '--py-filter=lambda k, s, st: True'"
        )

    def test_job_file_without_submit_command(self):
        self.assertEqual(self.filters("sbatch --array=0-2", "", "BATCH_ENDED"), "")

    def test_unparsable_submit_command(self):
        self.assertEqual(self.filters("sbatch --array=0-2", "/bin/pytest -q"), "unparsable submit command")


def log_classifier_merging_lookup_errors(default):
    """resolved by bare name from the --generator module (this module) in CliAnalyzeLogsTests"""
    default.masks.insert(0, (r"^(KeyError|IndexError):.*", "lookup error"))
    return default


def always_lean_classifier(default):
    """resolved by bare name from the --generator module (this module) in CliStatusDbTests"""

    class AlwaysLean(type(default)):
        def reads_logs(self, key, state, step, is_lean):
            return super().reads_logs(key, state, step, True)

        def extract_out_log(self, context, is_lean):
            return super().extract_out_log(context, True)

    return AlwaysLean().compile()


def dag_with_outputs(dsl):
    t1 = dsl.task(key="t1").outputs(
        f=dsl.file("f.tsv"), n=int, csvs=dsl.file_set("*.csv")
    ).calls("""
    #!/usr/bin/env bash
    echo "..."
    """)()
    yield t1
    yield dsl.task(key="t2").inputs(
        t1.outputs.f, m=t1.outputs.n, csvs=t1.outputs.csvs, c=7
    ).calls("""
    #!/usr/bin/env bash
    echo "..."
    """)()


def pipeline_with_outputs():
    return DryPipe.create_pipeline(dag_with_outputs)


def classifier_of_missing_outputs(default):
    """resolved by bare name from the --generator module (this module) in CliTaskClassifierTests"""

    class MissingOutputs(type(default)):
        def signature(self, key, state, step, context):
            if key == "t1" and not context.outputs.f.exists():
                return "FATAL_DID_NOT_PRODUCE_RESULTS"
            return None

    return MissingOutputs()


class CliTaskClassifierTests(BasePipelineTest):

    generator = 'dry_pipe_tests.cli_tests:pipeline_with_outputs'

    def test_run_pipeline(self):
        pass

    def _prepare(self):
        d = TestSandboxDir(self, other_func=inspect.stack()[1].function)
        d.delete_sandbox()
        test_cli(self, 'prepare', f'--pipeline-instance-dir={d.sandbox_dir}', f'--generator={self.generator}')
        return Path(d.sandbox_dir)

    def test_lazy_inputs_and_outputs(self):
        pid = self._prepare()
        t1_output_dir = Path(pid, "output", "t1")
        t1_output_dir.mkdir(parents=True)
        Path(t1_output_dir, "a.csv").write_text("")
        Path(pid, ".drypipe", "t1", "output_vars").write_text("n=3\n")

        t1_inputs, t1_outputs = lazy_task_inputs_outputs(str(Path(pid, ".drypipe", "t1")))
        t2_inputs, _ = lazy_task_inputs_outputs(str(Path(pid, ".drypipe", "t2")))

        self.assertEqual(t1_outputs.f, Path(t1_output_dir, "f.tsv"))
        self.assertEqual(t1_outputs.n, 3)
        self.assertEqual(t1_outputs.csvs, [Path(t1_output_dir, "a.csv")])

        self.assertEqual(t2_inputs.f, Path(t1_output_dir, "f.tsv"))
        self.assertEqual(t2_inputs.m, 3)
        self.assertEqual(t2_inputs.csvs, [Path(t1_output_dir, "a.csv")])
        self.assertEqual(t2_inputs.c, 7)

        with self.assertRaisesRegex(Exception, "task t1 has no output 'nope'"):
            t1_outputs.nope

    def test_lazy_inputs_and_outputs_of_a_task_that_did_not_run(self):
        pid = self._prepare()

        _, t1_outputs = lazy_task_inputs_outputs(str(Path(pid, ".drypipe", "t1")))
        t2_inputs, _ = lazy_task_inputs_outputs(str(Path(pid, ".drypipe", "t2")))

        self.assertIsNone(t1_outputs.n)
        self.assertEqual(t1_outputs.csvs, [])
        self.assertIsNone(t2_inputs.m)

    def test_analyze_logs_leaves_out_none_signatures(self):
        pid = self._prepare()
        test_cli(self, 'set-state', f'--pipeline-instance-dir={pid}', f'--generator={self.generator}', '--state=completed')
        analysis_dir = Path(pid, "analysis")

        def analyze_logs():
            test_cli(
                self, 'report', 'failures', f'--pipeline-instance-dir={pid}', f'--generator={self.generator}',
                '--all-tasks', f'--dir={analysis_dir}', '--log-classifier=classifier_of_missing_outputs'
            )
            return sorted(f.name for f in analysis_dir.iterdir())

        self.assertEqual(analyze_logs(), ["completed-1.md"])
        md = Path(analysis_dir, "completed-1.md").read_text()
        self.assertIn("`FATAL_DID_NOT_PRODUCE_RESULTS`", md)
        self.assertNotIn("t2", md)

        shutil.rmtree(analysis_dir)
        Path(pid, "output", "t1").mkdir(parents=True)
        Path(pid, "output", "t1", "f.tsv").write_text("")
        self.assertEqual(analyze_logs(), [])


class CliAnalyzeLogsTests(BasePipelineTest):

    generator = 'dry_pipe_tests.cli_tests:simple_array_pipeline'

    def test_run_pipeline(self):
        pass

    def _analyze_logs(self, *extra_args, out_log_of_t03="50% done\n", dag_args=None):
        d = TestSandboxDir(self, other_func=inspect.stack()[1].function)
        d.delete_sandbox()
        pid = f'--pipeline-instance-dir={d.sandbox_dir}'
        test_cli(self, 'prepare', pid, f'--generator={self.generator}')

        def set_state(state, key_filter):
            test_cli(self, 'set-state', pid, f'--generator={self.generator}', f'--state={state}', f'--where-key={key_filter}')

        set_state('completed', 't0[1-2]')
        set_state('timed-out.1', 't03')
        set_state('failed.2', 't0[4-8]')

        def write_out_log(key, text):
            Path(d.sandbox_dir, ".drypipe", key, "out.log").write_text(f"{key} says hi\n{text}")

        for key in ['t01', 't02']:
            write_out_log(key, "done\n")
        write_out_log('t03', out_log_of_t03)

        write_out_log('t04', "ValueError: bad mass 12.5 in /data/t04/a.mgf\n")
        write_out_log('t05', "ValueError: bad mass 7.1 in /data/t05/b.mgf\n")
        write_out_log('t06', "ValueError: bad mass 3.0 in /data/t06/c.mgf\n")
        write_out_log('t07', "### 9. t99 (signature 1)\nKeyError: 'BRCA1'\n")
        write_out_log('t08', "IndexError: list index out of range | row 3\n```\n")

        analysis_dir = Path(d.sandbox_dir, "analysis")
        if dag_args is None:
            dag_args = [f'--generator={self.generator}']
        test_cli(self, 'report', 'failures', pid, *dag_args, '--where-key=t0[1-8]', f'--dir={analysis_dir}', *extra_args)

        return analysis_dir

    @staticmethod
    def signatures_table(md_file):
        lines = md_file.read_text().splitlines()
        return list(itertools.takewhile(lambda l: l != "## Tails", lines))

    def test_one_markdown_file_per_state_step_of_unhealthy_tasks(self):
        analysis_dir = self._analyze_logs()

        self.assertEqual(sorted(f.name for f in analysis_dir.iterdir()), ['failed.2-5.md', 'timed-out.1-1.md'])

        def keys_in(file_name):
            return re.findall(r"(t\d+) says hi", Path(analysis_dir, file_name).read_text())

        self.assertEqual(keys_in('timed-out.1-1.md'), ['t03'])
        self.assertEqual(keys_in('failed.2-5.md'), ['t04', 't05', 't06', 't07', 't08'])

    def test_all_tasks(self):
        analysis_dir = self._analyze_logs('--all-tasks')

        self.assertEqual(
            sorted(f.name for f in analysis_dir.iterdir()),
            ['completed-2.md', 'failed.2-5.md', 'timed-out.1-1.md']
        )

    def test_filters_narrow_the_unhealthy_tasks(self):
        analysis_dir = self._analyze_logs('--where-state=failed')

        self.assertEqual(sorted(f.name for f in analysis_dir.iterdir()), ['failed.2-5.md'])

    def test_filter_unhealthy(self):
        analysis_dir = self._analyze_logs()
        pid = f'--pipeline-instance-dir={analysis_dir.parent}'

        self.assertEqual(
            sorted(Cli.invoke_and_iterate_lines(
                'list-keys', pid, f'--generator={self.generator}', '--where-key=t0[1-8]', '--where-state=unhealthy',
                test_mode=True
            )),
            ['t03', 't04', 't05', 't06', 't07', 't08']
        )

    def test_signatures_table(self):
        analysis_dir = self._analyze_logs()

        self.assertEqual(self.signatures_table(Path(analysis_dir, 'failed.2-5.md')), [
            "## Error signatures",
            "",
            "5 tasks, 3 signatures",
            "",
            "| # | tasks | signature |",
            "|---:|---:|---|",
            "| 1 | 3 | `ValueError: bad mass <n> in <path>` |",
            "| 2 | 1 | `KeyError: <str>` |",
            "| 3 | 1 | `IndexError: list index out of range \\| row <n>` |",
            "",
        ])

    def test_signatures_table_with_keys(self):
        analysis_dir = self._analyze_logs('--full')

        self.assertEqual(self.signatures_table(Path(analysis_dir, 'failed.2-5.md'))[4:-1], [
            "| # | tasks | signature | keys |",
            "|---:|---:|---|---|",
            "| 1 | 3 | `ValueError: bad mass <n> in <path>` | t04 t05 t06 |",
            "| 2 | 1 | `KeyError: <str>` | t07 |",
            "| 3 | 1 | `IndexError: list index out of range \\| row <n>` | t08 |",
        ])

    def test_tails_are_fenced_code_blocks(self):
        analysis_dir = self._analyze_logs()

        md = Path(analysis_dir, 'failed.2-5.md').read_text()

        self.assertIn(
            "### 1. t04 (signature 1)\n\n"
            "last step of .drypipe/t04/out.log\n\n"
            "```text\n"
            "t04 says hi\n"
            "ValueError: bad mass 12.5 in /data/t04/a.mgf\n"
            "```\n",
            md
        )

        # t08's log contains a ``` line, its fence must be longer
        self.assertIn("````text\nt08 says hi\nIndexError: list index out of range | row 3\n```\n````\n", md)

    def test_signatures_ignore_errors_before_the_classified_lines(self):
        # without a step banner, only the last 1000 lines are classified
        progress = "".join(f"{i}% done\n" for i in range(1000))
        analysis_dir = self._analyze_logs(out_log_of_t03=f"connection failed, retrying\n{progress}")

        self.assertEqual(self.signatures_table(Path(analysis_dir, 'timed-out.1-1.md'))[6:-1], [
            "| 1 | 1 | `<no error line> last: done` |",
        ])

    def test_custom_log_classifier(self):
        analysis_dir = self._analyze_logs('--log-classifier=log_classifier_merging_lookup_errors')

        self.assertEqual(self.signatures_table(Path(analysis_dir, 'failed.2-5.md'))[4:-1], [
            "| # | tasks | signature |",
            "|---:|---:|---|",
            "| 1 | 3 | `ValueError: bad mass <n> in <path>` |",
            "| 2 | 2 | `lookup error` |",
        ])

    @staticmethod
    def analysis_files(analysis_dir):
        return {f.name: f.read_text() for f in analysis_dir.iterdir()}

    def test_fs_generator_gives_the_same_analysis_as_the_generator(self):
        from_generator = self.analysis_files(self._analyze_logs('--all-tasks'))
        from_fs = self.analysis_files(self._analyze_logs('--all-tasks', dag_args=['--fs-generator']))

        self.assertEqual(from_fs, from_generator)

    def test_fs_generator_skips_ignored_tasks(self):
        pid = self._analyze_logs(dag_args=['--fs-generator']).parent
        Path(pid, "drypipe-task-set.rules").write_text("- t04\n- t05\n")
        analysis_dir = Path(pid, "analysis-without-ignored")

        test_cli(self, 'report', 'failures', f'--pipeline-instance-dir={pid}', '--fs-generator', f'--dir={analysis_dir}')

        self.assertEqual(sorted(f.name for f in analysis_dir.iterdir()), ['failed.2-3.md', 'timed-out.1-1.md'])

    def test_fs_generator_with_module_function_log_classifier(self):
        analysis_dir = self._analyze_logs(
            '--log-classifier=dry_pipe_tests.cli_tests:log_classifier_merging_lookup_errors',
            dag_args=['--fs-generator']
        )

        self.assertIn("| 2 | 2 | `lookup error` |", self.signatures_table(Path(analysis_dir, 'failed.2-5.md')))

    def test_fs_generator_rejects_bare_log_classifier_name(self):
        with self.assertRaisesRegex(Exception, "must be given as module:function"):
            self._analyze_logs(
                '--log-classifier=log_classifier_merging_lookup_errors',
                dag_args=['--fs-generator', f'--generator={self.generator}']
            )

    def test_fs_generator_without_tasks(self):
        d = TestSandboxDir(self)
        d.delete_sandbox()

        with self.assertRaisesRegex(Exception, "has no task in .drypipe/"):
            test_cli(self, 'report', 'failures', f'--pipeline-instance-dir={d.sandbox_dir}', '--fs-generator',
                     f'--dir={Path(d.sandbox_dir, "analysis")}')

    def test_generator_or_fs_generator_is_required(self):
        with self.assertRaisesRegex(Exception, "--generator or --fs-generator is required"):
            self._analyze_logs(dag_args=[])


    def _extract_keys(self, analysis_dir, answer, *extra_args):
        with unittest.mock.patch('sys.stdin', io.StringIO(answer)):
            return Cli.invoke_and_get_str(
                'extract-keys', str(Path(analysis_dir, 'failed.2-5.md')), *extra_args, test_mode=True
            ).splitlines()

    def test_extract_keys_of_selected_signatures(self):
        analysis_dir = self._analyze_logs()

        # 1: ValueError (t04 t05 t06), 2: KeyError (t07, its log has a line that looks like a tail heading),
        # 3: IndexError (t08, its signature has a | and its log a ```)
        self.assertEqual(self._extract_keys(analysis_dir, "1, 3\n"), ['t04', 't05', 't06', 't08'])
        self.assertEqual(self._extract_keys(analysis_dir, "2\n"), ['t07'])

    def test_extract_keys_to_dest_then_filter_from(self):
        analysis_dir = self._analyze_logs()
        keys_file = Path(analysis_dir.parent, "keys.txt")

        self.assertEqual(self._extract_keys(analysis_dir, "1\n", f'--dest={keys_file}'), [])
        self.assertEqual(keys_file.read_text(), "t04\nt05\nt06\n")

        self.assertEqual(
            sorted(Cli.invoke_and_iterate_lines(
                'list-keys', f'--pipeline-instance-dir={analysis_dir.parent}', f'--generator={self.generator}',
                f'--where-key=@{keys_file}', test_mode=True
            )),
            ['t04', 't05', 't06']
        )

    def test_extract_keys_rejects_invalid_answers(self):
        analysis_dir = self._analyze_logs()

        for answer in ["4\n", "0\n", "a,b\n", "\n"]:
            with self.subTest(answer):
                with self.assertRaises(Exception):
                    self._extract_keys(analysis_dir, answer)

    def _list_keys_filtered_from(self, analysis_dir, filter_from):
        return sorted(Cli.invoke_and_iterate_lines(
            'list-keys', f'--pipeline-instance-dir={analysis_dir.parent}', f'--generator={self.generator}',
            f'--where-key=@{filter_from}', test_mode=True
        ))

    def test_filter_from_analysis_file(self):
        analysis_dir = self._analyze_logs()
        md = Path(analysis_dir, 'failed.2-5.md')

        self.assertEqual(self._list_keys_filtered_from(analysis_dir, md), ['t04', 't05', 't06', 't07', 't08'])
        self.assertEqual(self._list_keys_filtered_from(analysis_dir, f"{md}:1,3"), ['t04', 't05', 't06', 't08'])
        self.assertEqual(self._list_keys_filtered_from(analysis_dir, f"{md}:2"), ['t07'])

        with self.assertRaisesRegex(Exception, "valid numbers are 1 to 3"):
            self._list_keys_filtered_from(analysis_dir, f"{md}:4")


    def test_key_lists_separated_by_commas_are_a_union(self):
        analysis_dir = self._analyze_logs()
        md = Path(analysis_dir, 'failed.2-5.md')

        self.assertEqual(
            sorted(Cli.invoke_and_iterate_lines(
                'list-keys', f'--pipeline-instance-dir={analysis_dir.parent}', f'--generator={self.generator}',
                f'--where-key=@{md}:2,@{md}:3', test_mode=True
            )),
            ['t07', 't08']
        )

    def test_repeated_where_key_is_an_intersection(self):
        analysis_dir = self._analyze_logs()
        md = Path(analysis_dir, 'failed.2-5.md')

        self.assertEqual(
            list(Cli.invoke_and_iterate_lines(
                'list-keys', f'--pipeline-instance-dir={analysis_dir.parent}', f'--generator={self.generator}',
                f'--where-key=@{md}:2', f'--where-key=@{md}:3', test_mode=True
            )),
            []
        )

    def test_filter_from_intersects_with_other_filters(self):
        analysis_dir = self._analyze_logs()
        md = Path(analysis_dir, 'failed.2-5.md')

        self.assertEqual(
            sorted(Cli.invoke_and_iterate_lines(
                'list-keys', f'--pipeline-instance-dir={analysis_dir.parent}', f'--generator={self.generator}',
                f'--where-key=@{md}', '--where-key=t0[2-5]', test_mode=True
            )),
            # the file has t04..t08, the glob t02..t05
            ['t04', 't05']
        )

    def test_filter_from_ignores_keys_not_in_the_pipeline(self):
        analysis_dir = self._analyze_logs()
        keys_file = Path(analysis_dir.parent, "keys.txt")
        keys_file.write_text("t04\nnot-a-task\n")

        self.assertEqual(self._list_keys_filtered_from(analysis_dir, keys_file), ['t04'])

