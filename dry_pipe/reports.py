import csv
import statistics
from pathlib import Path

from dry_pipe.core_lib import format_seconds_to_hhmmss
from dry_pipe.step_metrics import step_records_in_log, STEP_RECORD_FIELDS


def timers_for_tasks(pipeline_instance_dir, task_keys, include_steps=False):
    """
    task_keys is the already filtered selection of tasks (see Cli.filter_key_state_step), tasks
    that have no drypipe.log yet (never launched) are silently skipped
    """
    for task_key in task_keys:
        task_log_file = Path(pipeline_instance_dir, ".drypipe", task_key, "drypipe.log")
        if not task_log_file.exists():
            continue
        for label, h_m_s, s in parse_timers_in_log(task_log_file):
            if not include_steps and label.startswith("STEP-"):
                continue
            yield task_key, label, h_m_s, s


def parse_timers_in_log(drypipe_log):
    """
    yields (label, hh:mm:ss, seconds) for every timer in the log.

    Tasks that are timed out or killed log their TIME_ELAPSED_FOR like any other, from the
    signal handlers, see TaskProcess._log_elapsed_for_active_time_loggers. A task that dies
    without its handlers running (SIGKILL, node failure) logs none, and is absent from the
    report: there is no elapsed time to read anywhere.
    """

    with open(drypipe_log, "r") as log:
        c = 0
        for line in log:
            c += 1
            try:
                parts = line.split("TIME_ELAPSED_FOR:")
                if len(parts) < 2:
                    continue
                label, p2 = parts[1].split(":", 1)
                time_h_m_s, time_s = p2.split(",")
                yield label, time_h_m_s.strip(), time_s.strip()
            except Exception:
                raise Exception(f"Error parsing line : {c} in log {drypipe_log}")


RESOURCES_COLUMNS = ["key", "step", "state", *STEP_RECORD_FIELDS[1:]]
RESOURCES_SORT_COLUMNS = ["started", "ended", "elapsed", "cpus", "cpu_time", "cpu_eff", "max_rss"]


def step_records_for_tasks(pipeline_instance_dir, key_states):
    """step records (see step_records_in_log) of the tasks, with their key and state, tasks without drypipe.log are skipped"""
    for key, state in key_states:
        drypipe_log = Path(pipeline_instance_dir, ".drypipe", key, "drypipe.log")
        if drypipe_log.exists():
            for record in step_records_in_log(drypipe_log):
                yield {"key": key, "state": state, **record}


def write_resources_report(records, file, sort_column=None, as_tsv=False):
    """
    one row per step, ordered by key and step, or by sort_column: started and ended ascending, the others descending,
    unknown values last. In tsv: a header and raw values (ISO times, seconds, bytes), else a table, followed by
    the median and max of each step when the records are of more than one task
    """

    def sort_key(record):
        value = record[sort_column]
        if value is None:
            return 1, 0
        return 0, value if sort_column in ("started", "ended") else -value

    records = sorted(records, key=lambda r: (r["key"], r["step"]))
    if sort_column is not None:
        records = sorted(records, key=sort_key)

    if as_tsv:
        writer = csv.writer(file, delimiter="\t", lineterminator="\n")
        writer.writerow(RESOURCES_COLUMNS)
        writer.writerows([r[c] for c in RESOURCES_COLUMNS] for r in records)
        return

    def formatted(column, value):
        if value is None:
            return "-"
        if column in ("started", "ended"):
            # as in the logs, without the utc offset
            return value[:19].replace("T", " ")
        if column in ("elapsed", "cpu_time"):
            return format_seconds_to_hhmmss(round(value))
        if column == "cpu_eff":
            return f"{value:.0%}"
        if column == "max_rss":
            return f"{value / 2**30:.1f}G" if value >= 2**30 else f"{value / 2**20:.0f}M"
        if column == "cpus" and isinstance(value, float):
            return f"{value:g}"
        return str(value)

    def write_table(header, rows, numeric_columns):
        widths = [max(len(cell) for cell in column) for column in zip(header, *rows)]
        for row in [header, *rows]:
            cells = (
                cell.rjust(width) if name in numeric_columns else cell.ljust(width)
                for name, cell, width in zip(header, row, widths)
            )
            print("  ".join(cells).rstrip(), file=file)

    numeric = {"step", "elapsed", "cpus", "cpu_time", "cpu_eff", "max_rss", "exit_code"}
    write_table(RESOURCES_COLUMNS, [[formatted(c, r[c]) for c in RESOURCES_COLUMNS] for r in records], numeric)

    if len({r["key"] for r in records}) < 2:
        return

    def summary_rows():
        summarized = ["elapsed", "cpus", "cpu_time", "cpu_eff", "max_rss"]
        for step in sorted({r["step"] for r in records}):
            of_step = [r for r in records if r["step"] == step]
            for stat_name, stat in [("median", statistics.median), ("max", max)]:
                stats = (
                    stat(values) if values else None
                    for values in ([r[c] for r in of_step if r[c] is not None] for c in summarized)
                )
                yield [str(step), str(len(of_step)), stat_name, *(formatted(c, v) for c, v in zip(summarized, stats))]

    print("\nsummary by step", file=file)
    write_table(["step", "tasks", "stat", "elapsed", "cpus", "cpu_time", "cpu_eff", "max_rss"], list(summary_rows()), numeric | {"tasks"})


if __name__ == "__main__":

    for t in parse_timers_in_log(Path("/home/maxl/dev/OpenProt/drypipe.log")):
        print(f"{t[0]}\t{t[1]}\t{t[2]}")
