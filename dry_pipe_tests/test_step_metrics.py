import contextlib
import io
import logging
import os
import sqlite3
import subprocess
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from dry_pipe import DryPipe, TaskConf
from dry_pipe.cli import Cli, CliUsageError
from dry_pipe.pipeline_instance import PipelineInstance
from dry_pipe.reports import write_resources_report
from dry_pipe.step_metrics import parse_duration_seconds, sample_process_tree, StepSampler, is_metrics_line, step_records_in_log
from dry_pipe.task_classifier import RuntimeMetrics
from dry_pipe.task_process import TaskProcess
# imported via an alias so unittest does not collect the base class as a test of this module
import dry_pipe_tests.base_pipeline_test as _bpt
from dry_pipe_tests.cli_tests import create_cli

# a child that holds 50 MB, under a bash that waits for it
_allocate_and_sleep = """python3 -c 'import time; b = bytearray(50 * 2**20); b[::4096] = b"x" * len(b[::4096]); time.sleep(2.5)'"""


@DryPipe.python_call()
def sleep_in_python_call():
    time.sleep(1.5)


def metrics_lines(log_lines, kind, step):
    return [line for line in log_lines if f"#>drypipe:{kind} step={step} " in line]


def logged_metrics_lines(drypipe_log_lines):
    """the metrics lines of drypipe.log, without the logger's prefix"""
    return [
        line.partition(" - INFO - ")[2] for line in drypipe_log_lines
        if is_metrics_line(line.partition(" - INFO - ")[2])
    ]


class StepMetricsUnitTests(unittest.TestCase):

    def test_durations(self):
        self.assertEqual(parse_duration_seconds("90s"), 90)
        self.assertEqual(parse_duration_seconds("30m"), 1800)
        self.assertEqual(parse_duration_seconds("2h"), 7200)
        self.assertEqual(parse_duration_seconds("45"), 45)
        self.assertEqual(parse_duration_seconds("0"), 0)
        for invalid in ["1.5h", "often", "-1m", "", "10d"]:
            with self.assertRaises(ValueError):
                parse_duration_seconds(invalid)

    def test_task_conf_rejects_an_invalid_duration(self):
        with self.assertRaises(ValueError):
            TaskConf(log_metrics_every="often")

    def test_sample_of_a_process_tree(self):
        with subprocess.Popen(["bash", "-c", f"{_allocate_and_sleep}; true"]) as p:
            time.sleep(1)
            sample = sample_process_tree(p.pid)
            p.wait()

        self.assertEqual(sample["processes"], 2)
        self.assertGreater(sample["max_rss"], 50 * 2**20)
        self.assertGreater(sample["mem"], 50 * 2**20)

    def test_sample_of_a_process_with_parentheses_and_spaces_in_its_name(self):
        with tempfile.TemporaryDirectory() as d:
            script = Path(d, "a) (b c")
            script.write_text("#!/bin/sh\nsleep 2\n")
            script.chmod(0o755)

            with subprocess.Popen(["bash", "-c", f"'{script}'; true"]) as p:
                time.sleep(0.5)
                sample = sample_process_tree(p.pid)
                p.wait()

        # bash, the script, and its sleep
        self.assertEqual(sample["processes"], 3)

    def test_sample_of_an_ended_process(self):
        with subprocess.Popen(["true"]) as p:
            p.wait()
        self.assertEqual(sample_process_tree(p.pid)["processes"], 0)

    def test_sampler_logs_until_stopped(self):
        logged = []
        with subprocess.Popen(["sleep", "2.5"]) as p:
            with StepSampler(1, 3, p.pid, logged.append, None):
                p.wait()
        time.sleep(1.5)

        self.assertEqual(len(logged), 2)
        self.assertTrue(all(line.startswith("#>drypipe:step-sample step=3 ") for line in logged))

    def test_no_sample_for_a_step_shorter_than_the_interval(self):
        logged = []
        with subprocess.Popen(["true"]) as p:
            with StepSampler(1, 0, p.pid, logged.append, None):
                p.wait()
        time.sleep(1.5)

        self.assertEqual(logged, [])


def write_drypipe_log(directory, messages):
    """a drypipe.log of messages logged at INFO"""
    drypipe_log = Path(directory, "drypipe.log")
    drypipe_log.write_text("".join(f"2026-12-03 14:00:00-0500 - INFO - {m}\n" for m in messages))
    return drypipe_log


def step_lines(step, started, ended, elapsed, cpu_time, max_rss, cpus=8, exit_code=0):
    return [
        f"#>drypipe:step-start step={step} job=8812345 at={started} | bash step-{step}.sh",
        f"#>drypipe:step-metrics step={step} at={ended} cpu_time={cpu_time} max_rss={max_rss} cpus={cpus} exit_code={exit_code} hostname=rc12",
        f"TIME_ELAPSED_FOR:STEP-{step}: 00:00:00, {elapsed}"
    ]


class StepRecordsTests(unittest.TestCase):

    def setUp(self):
        tmp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(tmp_dir.cleanup)
        self.dir = tmp_dir.name

    def records(self, messages):
        return list(step_records_in_log(write_drypipe_log(self.dir, messages)))

    def test_records_of_steps(self):
        [step0, step1] = self.records([
            *step_lines(0, "2026-12-03T14:00:00-05:00", "2026-12-03T14:10:00-05:00", 600.0, 2400.0, 1024),
            "#>drypipe:step-sample step=1 at=2026-12-03T14:40:00-05:00 elapsed=1800 cpu_time=9.0 mem=1 max_rss=99999 processes=2",
            *step_lines(1, "2026-12-03T14:10:01-05:00", "2026-12-03T15:10:01-05:00", 3600.0, 7200.0, 2048, cpus=4, exit_code=-9),
            "TIME_ELAPSED_FOR:TASK: 01:10:01, 4201.0"
        ])
        self.assertEqual(step0, {
            "step": 0, "started": "2026-12-03T14:00:00-05:00", "ended": "2026-12-03T14:10:00-05:00", "elapsed": 600.0,
            "cpus": 8, "cpu_time": 2400.0, "cpu_eff": 0.5, "max_rss": 1024, "exit_code": 0, "hostname": "rc12"
        })
        self.assertEqual((step1["cpus"], step1["max_rss"], step1["exit_code"], step1["cpu_eff"]), (4, 2048, -9, 0.5))

    def test_a_restarted_step_has_the_values_of_its_last_attempt(self):
        [step0] = self.records([
            *step_lines(0, "2026-12-03T14:00:00-05:00", "2026-12-03T14:10:00-05:00", 600.0, 2400.0, 1024),
            "restarted",
            # the job of the last attempt was killed, with drypipe: no end
            "#>drypipe:step-start step=0 job=8812999 at=2026-12-03T16:00:00-05:00 | bash step-0.sh"
        ])
        self.assertEqual(step0, {"step": 0, "started": "2026-12-03T16:00:00-05:00", **dict.fromkeys(
            ["ended", "elapsed", "cpus", "cpu_time", "cpu_eff", "max_rss", "exit_code", "hostname"]
        )})

    def test_lines_not_logged_by_drypipe_and_malformed_lines_are_ignored(self):
        drypipe_log = write_drypipe_log(self.dir, [
            "#>drypipe:step-metrics step=x at=2026-12-03T14:10:00-05:00 cpu_time=1.0",
            "#>drypipe:step-metrics step=0 at=2026-12-03T14:10:00-05:00 cpu_time=abc",
            "TIME_ELAPSED_FOR:STEP-0: garbage",
            "#>drypipe:step-metrics step=0 at=2026-12-03T14:10:00-05:00 cpu_time=5.0 unknown=x",
        ])
        with open(drypipe_log, "a") as log:
            log.write("#>drypipe:step-metrics step=0 at=2026-12-03T14:11:00-05:00 cpu_time=999.0\n")

        [step0] = step_records_in_log(drypipe_log)
        # no step-start: the values of the step-metrics line
        self.assertEqual((step0["started"], step0["ended"], step0["cpu_time"]), (None, "2026-12-03T14:10:00-05:00", 5.0))
        self.assertIsNone(step0["cpu_eff"])


class ResourcesReportTests(unittest.TestCase):

    @staticmethod
    def record(key, step, state="completed", **values):
        fields = ["started", "ended", "elapsed", "cpus", "cpu_time", "cpu_eff", "max_rss", "exit_code", "hostname"]
        return {"key": key, "step": step, "state": state, **dict.fromkeys(fields), **values}

    def report(self, records, **kwargs):
        output = io.StringIO()
        write_resources_report(records, output, **kwargs)
        return output.getvalue().splitlines()

    def complete(self, key, step, elapsed, max_rss, cpu_eff):
        return self.record(
            key, step, started="2026-12-03T14:02:10-05:00", ended="2026-12-03T15:13:03-05:00", elapsed=elapsed, cpus=8,
            cpu_time=elapsed * 8 * cpu_eff, cpu_eff=cpu_eff, max_rss=max_rss, exit_code=0, hostname="rc12"
        )

    def test_table_of_one_task(self):
        lines = self.report([self.complete("t1", 1, 4253.0, int(14.2 * 2**30), 0.81), self.complete("t1", 0, 130.0, 300 * 2**20, 0.12)])
        self.assertEqual(lines[0].split(), ["key", "step", "state", "started", "ended", "elapsed", "cpus", "cpu_time", "cpu_eff", "max_rss", "exit_code", "hostname"])
        self.assertEqual(
            lines[1].split(),
            ["t1", "0", "completed", "2026-12-03", "14:02:10", "2026-12-03", "15:13:03", "00:02:10", "8", "00:02:05", "12%", "300M", "0", "rc12"]
        )
        self.assertEqual(lines[2].split()[-5:], ["07:39:19", "81%", "14.2G", "0", "rc12"])
        # no summary for a single task
        self.assertEqual(len(lines), 3)

    def test_summary_by_step_of_many_tasks(self):
        lines = self.report([
            self.complete("t1", 0, 100.0, 2 * 2**30, 0.5),
            self.complete("t2", 0, 300.0, 4 * 2**30, 1.0),
            self.complete("t3", 0, 200.0, 3 * 2**30, 0.25),
            self.record("t3", 1, state="failed", started="2026-12-03T16:00:00-05:00"),
        ])
        summary = lines[lines.index("summary by step") + 1:]
        self.assertEqual(summary[0].split(), ["step", "tasks", "stat", "elapsed", "cpus", "cpu_time", "cpu_eff", "max_rss"])
        self.assertEqual(summary[1].split(), ["0", "3", "median", "00:03:20", "8", "00:06:40", "50%", "3.0G"])
        self.assertEqual(summary[2].split(), ["0", "3", "max", "00:05:00", "8", "00:40:00", "100%", "4.0G"])
        self.assertEqual(summary[3].split(), ["1", "1", "median", "-", "-", "-", "-", "-"])
        # a step with no end
        self.assertEqual(lines[4].split()[:7], ["t3", "1", "failed", "2026-12-03", "16:00:00", "-", "-"])

    def test_sort_descending_unknown_values_last(self):
        lines = self.report([
            self.record("t1", 0),
            self.complete("t2", 0, 100.0, 2**30, 0.5),
            self.complete("t3", 0, 100.0, 3 * 2**30, 0.5),
        ], sort_column="max_rss")
        self.assertEqual([line.split()[0] for line in lines[1:4]], ["t3", "t2", "t1"])

    def test_tsv_has_raw_values(self):
        lines = self.report([self.complete("t1", 0, 130.0, 1024, 0.12), self.record("t2", 0)], as_tsv=True)
        self.assertEqual(lines, [
            "key\tstep\tstate\tstarted\tended\telapsed\tcpus\tcpu_time\tcpu_eff\tmax_rss\texit_code\thostname",
            "t1\t0\tcompleted\t2026-12-03T14:02:10-05:00\t2026-12-03T15:13:03-05:00\t130.0\t8\t124.8\t0.12\t1024\t0\trc12",
            "t2\t0\tcompleted\t\t\t\t\t\t\t\t\t",
        ])


class StepMetricsPipelineTest(_bpt.BasePipelineTest):
    """samples every second, also in out.log, a bash step and a python call run as a subprocess"""

    def dag_gen(self, dsl):
        task_conf = self.task_conf()
        task_conf.log_metrics_every = "1s"
        task_conf.metrics_in_out_log = True

        yield dsl.task(
            key="t1",
            task_conf=task_conf
        ).calls(
            f"""
            #!/usr/bin/bash
            echo hello
            {_allocate_and_sleep}
            """
        ).calls(
            sleep_in_python_call
        )()

    def control_dir(self):
        return Path(self.pipeline_instance_dir, ".drypipe", "t1")

    def drypipe_log_lines(self):
        return Path(self.control_dir(), "drypipe.log").read_text().splitlines()

    def out_log_lines(self):
        return Path(self.control_dir(), "out.log").read_text().splitlines()

    def validate(self, tasks_by_keys):
        self.assertTrue(tasks_by_keys["t1"].is_completed())
        drypipe_log = self.drypipe_log_lines()

        for step in [0, 1]:
            self.assertEqual(len(metrics_lines(drypipe_log, "step-metrics", step)), 1)
            self.assertGreaterEqual(len(metrics_lines(drypipe_log, "step-sample", step)), 1)
        self.assertGreaterEqual(len(metrics_lines(drypipe_log, "step-sample", 0)), 2)

        self.assertEqual(
            [line for line in self.out_log_lines() if is_metrics_line(line)],
            logged_metrics_lines(drypipe_log)
        )

        metrics = RuntimeMetrics(Path(self.control_dir(), "drypipe.log"))
        self.assertGreater(metrics.max_rss, 50 * 2**20)
        self.assertEqual(metrics.exit_code, 0)
        self.assertGreater(metrics.cpus, 0)
        self.assertGreater(metrics.cpu_time, 0)

    def test_resources_report(self):
        self.run_pipeline()
        cli = create_cli(
            self, 'report', 'resource-usage', f'--pipeline-instance-dir={self.pipeline_instance_dir}',
            '--generator=dry_pipe_tests.test_step_metrics:step_metrics_pipeline', '--tsv'
        )
        cli.output = io.StringIO()
        cli.invoke()
        [header, *rows] = [line.split("\t") for line in cli.output.getvalue().splitlines()]

        self.assertEqual(header[:3], ["key", "step", "state"])
        self.assertEqual([row[:3] for row in rows], [["t1", "0", "completed"], ["t1", "1", "completed"]])
        for row in rows:
            values = dict(zip(header, row))
            self.assertLessEqual(values["started"], values["ended"])
            self.assertGreater(float(values["elapsed"]), 1)
            self.assertGreater(float(values["cpu_eff"]), 0)
            self.assertEqual(values["exit_code"], "0")
        self.assertGreater(int(rows[0][header.index("max_rss")]), 50 * 2**20)

        # started is the at= of the step-start banner of out.log
        banners = [line for line in self.out_log_lines() if line.startswith("#>drypipe:step-start step=1 ")]
        self.assertIn(f" at={rows[1][header.index('started')]} ", banners[-1])

    def test_report_requires_a_kind_and_rejects_options_of_other_kinds(self):
        self.run_pipeline()
        pid = f'--pipeline-instance-dir={self.pipeline_instance_dir}'
        generator = '--generator=dry_pipe_tests.test_step_metrics:step_metrics_pipeline'

        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            create_cli(self, 'report', pid, generator)

        for kind, option_of_another_kind in [("times", "--tsv"), ("resource-usage", "--include-steps"), ("failures", "--sort=max_rss")]:
            with self.assertRaisesRegex(CliUsageError, f"is an option of report .*, not of report {kind}"):
                create_cli(self, 'report', kind, pid, generator, option_of_another_kind).invoke()

        cli = create_cli(self, 'report', 'times', pid, generator, '--include-steps')
        cli.output = io.StringIO()
        cli.invoke()
        self.assertEqual([line.split("\t")[0] for line in cli.output.getvalue().splitlines()], ["STEP-0", "STEP-1", "TASK"])

    def test_status_db_task_step_metrics(self):
        self.run_pipeline()

        def iterate_key_state_steps():
            yield "t1", "completed", None

        PipelineInstance.write_status_db(
            self.pipeline_instance_dir, iterate_key_state_steps, lambda key, state, step: (None, None, None), "i1"
        )
        with sqlite3.connect(Path(self.pipeline_instance_dir, ".drypipe", "status.db")) as conn:
            rows = conn.execute(
                "select instance_name, key, step, exit_code, cpus > 0, max_rss > 0, started <= ended, elapsed > 0 "
                "from task_step_metrics order by step"
            ).fetchall()
        conn.close()
        self.assertEqual(rows, [("i1", "t1", 0, 0, 1, 1, 1, 1), ("i1", "t1", 1, 0, 1, 1, 1, 1)])

        PipelineInstance.write_status_db(
            self.pipeline_instance_dir, iterate_key_state_steps, lambda key, state, step: (None, None, None), "i1", as_tsv=True
        )
        tsv_rows = Path(self.pipeline_instance_dir, ".drypipe", "task_step_metrics.tsv").read_text().splitlines()
        self.assertEqual([row.split("\t")[:3] for row in tsv_rows], [["i1", "t1", "0"], ["i1", "t1", "1"]])

    def test_cli_options_override_the_task_conf(self):
        self.run_pipeline()
        samples_before = len(metrics_lines(self.drypipe_log_lines(), "step-sample", 0))
        out_log_metrics_before = [line for line in self.out_log_lines() if is_metrics_line(line)]

        Cli([
            "task",
            f"--pipeline-instance-dir={self.pipeline_instance_dir}",
            "--task-key=t1",
            "--at-step=0",
            "--log-metrics-every=0",
            "--no-metrics-in-out-log"
        ], test_mode=True).invoke()

        drypipe_log = self.drypipe_log_lines()
        self.assertEqual(len(metrics_lines(drypipe_log, "step-sample", 0)), samples_before)
        self.assertEqual(len(metrics_lines(drypipe_log, "step-metrics", 0)), 2)
        self.assertEqual([line for line in self.out_log_lines() if is_metrics_line(line)], out_log_metrics_before)

    def test_cli_options_are_exported_to_the_slurm_job(self):
        self.run_pipeline()
        cli = create_cli(
            self, 'sbatch-gen', f'--pipeline-instance-dir={self.pipeline_instance_dir}', '--task-key=t1',
            '--log-metrics-every=0', '--no-metrics-in-out-log'
        )
        cli.output = io.StringIO()
        cli.invoke()
        output = cli.output.getvalue()
        self.assertIn("DRYPIPE_LOG_METRICS_EVERY=0", output)
        self.assertIn("DRYPIPE_METRICS_IN_OUT_LOG=False", output)

    def test_slurm_job_reads_the_cli_options_from_its_env(self):
        self.run_pipeline()

        def task_process_with_env(env):
            with mock.patch.dict(os.environ, env):
                return TaskProcess(str(self.control_dir()), no_logger=True)

        tp = task_process_with_env({"DRYPIPE_LOG_METRICS_EVERY": "5m", "DRYPIPE_METRICS_IN_OUT_LOG": "False"})
        self.assertEqual(tp.log_metrics_every, "5m")
        self.assertIs(tp.metrics_in_out_log, False)

        tp = task_process_with_env({"DRYPIPE_METRICS_IN_OUT_LOG": "True"})
        self.assertIs(tp.metrics_in_out_log, True)

        with mock.patch.dict(os.environ):
            os.environ.pop("DRYPIPE_LOG_METRICS_EVERY", None)
            os.environ.pop("DRYPIPE_METRICS_IN_OUT_LOG", None)
            tp = TaskProcess(str(self.control_dir()), no_logger=True)
        self.assertIsNone(tp.log_metrics_every)
        self.assertIsNone(tp.metrics_in_out_log)


class StepMetricsOfAKilledStepTest(_bpt.BasePipelineTest):
    """a step killed by SIGKILL (ex: the OOM killer) fails the task, and its metrics are recorded"""

    def is_fail_test(self):
        return True

    def dag_gen(self, dsl):
        yield dsl.task(
            key="t1",
            task_conf=self.task_conf()
        ).calls(
            """
            #!/usr/bin/bash
            echo before kill
            kill -9 $$
            """
        )()

    def validate(self, tasks_by_keys):
        self.assertTrue(tasks_by_keys["t1"].is_failed())

        control_dir = Path(self.pipeline_instance_dir, ".drypipe", "t1")
        drypipe_log = Path(control_dir, "drypipe.log").read_text().splitlines()
        [step_metrics] = metrics_lines(drypipe_log, "step-metrics", 0)
        self.assertIn(" exit_code=-9 ", step_metrics)
        self.assertEqual(RuntimeMetrics(Path(control_dir, "drypipe.log")).exit_code, -9)

        # defaults: no samples for a step shorter than 30m, nothing in out.log
        self.assertEqual(metrics_lines(drypipe_log, "step-sample", 0), [])
        out_log = Path(control_dir, "out.log").read_text().splitlines()
        self.assertEqual([line for line in out_log if is_metrics_line(line)], [])



class StepMetricsErrorsDontFailTheStepTest(_bpt.BasePipelineTest):
    """
    errors while sampling or collecting metrics are logged, never raised, and the step's return code is intact.
    TaskProcess._wait_for_step_process is called directly: pipeline tests run tasks in another process
    """

    test_run_pipeline = None

    def dag_gen(self, dsl):
        task_conf = self.task_conf()
        task_conf.log_metrics_every = "1s"

        yield dsl.task(
            key="t1",
            task_conf=task_conf
        ).calls(
            """
            #!/usr/bin/bash
            echo hello
            """
        )()

    def setUp(self):
        super().setUp()
        self.create_pipeline_instance().run_sync(sleep_schedule=self.custom_sleep_schedule_parsed())

    def wait_for_step(self, command, *patches):
        """(return code of the step, lines logged), with patches applied while the step runs"""
        logger = logging.getLogger(f"test-step-metrics-{self.id()}")
        with self.assertLogs(logger, level="INFO") as logged:
            logger.info("step starts")
            with contextlib.ExitStack() as stack:
                for patch in patches:
                    stack.enter_context(patch)
                task_process = TaskProcess(str(Path(self.pipeline_instance_dir, ".drypipe", "t1")), no_logger=True)
                task_process.running_step_number = 0
                task_process.task_logger = logger
                with subprocess.Popen(["bash", "-c", command]) as p:
                    task_process._wait_for_step_process(p)
                    # the sampler logs from its own thread
                    time.sleep(0.5)
        return p.returncode, "\n".join(logged.output)

    def test_broken_proc_and_affinity(self):

        def broken(*args):
            raise OSError("broken /proc")

        return_code, logged = self.wait_for_step(
            "sleep 2.5; exit 3",
            mock.patch("dry_pipe.step_metrics.sample_process_tree", broken),
            mock.patch("os.sched_getaffinity", broken)
        )

        self.assertEqual(return_code, 3)
        self.assertGreaterEqual(logged.count("OSError: broken /proc"), 3)
        self.assertNotIn("#>drypipe:step-", logged)

    def test_sampler_that_cant_start(self):

        def broken(*args, **kwargs):
            raise RuntimeError("can't start new thread")

        return_code, logged = self.wait_for_step(
            "exit 4", mock.patch("dry_pipe.step_metrics.threading.Thread", broken)
        )

        self.assertEqual(return_code, 4)
        self.assertIn("can't start new thread", logged)
        self.assertIn("#>drypipe:step-metrics step=0 ", logged)
        self.assertIn(" exit_code=4 ", logged)

    def test_invalid_interval_in_env(self):
        return_code, logged = self.wait_for_step(
            "exit 5", mock.patch.dict(os.environ, {"DRYPIPE_LOG_METRICS_EVERY": "often"})
        )

        self.assertEqual(return_code, 5)
        self.assertIn("invalid duration 'often'", logged)
        self.assertIn(" exit_code=5 ", logged)

    def test_process_already_reaped(self):

        def already_reaped(*args):
            raise ChildProcessError()

        return_code, logged = self.wait_for_step("exit 0", mock.patch("os.wait4", already_reaped))

        self.assertEqual(return_code, 0)
        self.assertNotIn("#>drypipe:step-metrics", logged)


def step_metrics_pipeline():
    return StepMetricsPipelineTest().create_pipeline()


all_tests = [
    StepMetricsUnitTests,
    StepRecordsTests,
    ResourcesReportTests,
    StepMetricsPipelineTest,
    StepMetricsOfAKilledStepTest,
    StepMetricsErrorsDontFailTheStepTest
]
