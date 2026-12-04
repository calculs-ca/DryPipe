import json
import os
from pathlib import Path

from dry_pipe.state_file import StateFile
from dry_pipe.state_file_tracker import StateFileTracker
from dry_pipe.task import TaskInput


class FrozenTask:

    def __init__(self, key, control_dir):
        self.key = key
        self.control_dir = control_dir

    @property
    def inputs(self):
        with open(Path(self.control_dir, "task-conf.json")) as f:
            return [TaskInput.from_json(i) for i in json.load(f)["inputs"]]


class FrozenDAGGenerator:
    """
    the DAG as materialized in .drypipe/, read without running the DAG generator: a task is a
    sub directory of .drypipe/ having a state file
    """

    def __init__(self, pipeline_instance_dir, is_ignored=lambda key: False):
        self.pipeline_work_dir = Path(pipeline_instance_dir, ".drypipe")
        self.is_ignored = is_ignored

        if next(self._tasks_on_disk(), None) is None:
            raise Exception(
                f"{pipeline_instance_dir} has no task in .drypipe/, the DAG can't be read from the file system"
            )

    def _tasks_on_disk(self):
        """(key, state file path) of each task, ordered by key"""
        if not self.pipeline_work_dir.is_dir():
            return

        with os.scandir(self.pipeline_work_dir) as entries:
            control_dirs = sorted((e for e in entries if e.is_dir()), key=lambda e: e.name)

        for control_dir in control_dirs:
            state_file_path = StateFileTracker.find_state_file_path_if_exists(control_dir.path)
            if state_file_path is not None:
                yield control_dir.name, state_file_path.path

    def iterate_key_state_steps(self, key_universe=None):

        def is_selected(key):
            return not self.is_ignored(key) and (key_universe is None or key in key_universe)

        for key, state_file_path in self._tasks_on_disk():
            if is_selected(key):
                yield FrozenTask(key, self.pipeline_work_dir / key), StateFile(key, None, str(self.pipeline_work_dir), path=state_file_path)


class FrozenKeyList:
    """
    the keys saved by freeze-task-set, in the order the generator yielded them, a key per line,
    the key of an array child is followed by its array's key, tab separated
    """

    def __init__(self, pipeline_instance_dir, is_ignored=lambda key: False):
        self.path = FrozenKeyList.path_in(pipeline_instance_dir)
        self.pipeline_work_dir = Path(pipeline_instance_dir, ".drypipe")
        self.is_ignored = is_ignored

    @staticmethod
    def path_in(pipeline_instance_dir):
        return Path(pipeline_instance_dir, "drypipe-frozen-keys.tsv")

    @staticmethod
    def write(pipeline_instance_dir, tasks):
        """saves the keys of tasks, returns the number of keys saved"""
        tasks = list(tasks)
        array_key_of_child = {
            child.key: task.key
            for task in tasks if task.is_slurm_parent
            for child in task.inputs.children_tasks.value
        }

        def line(key):
            array_key = array_key_of_child.get(key)
            return f"{key}\n" if array_key is None else f"{key}\t{array_key}\n"

        path = FrozenKeyList.path_in(pipeline_instance_dir)
        tmp_path = path.with_name(f"{path.name}.tmp")
        tmp_path.write_text("".join(line(task.key) for task in tasks))
        os.replace(tmp_path, path)
        return len(tasks)

    def keys_and_array_keys(self):
        """(key, array key or None) of each frozen key"""
        with open(self.path) as f:
            for line in f:
                if line.strip() != "" and not line.startswith("#"):
                    key, _, array_key = line.rstrip("\n").partition("\t")
                    yield key, array_key or None

    def iterate_key_state_steps(self, key_universe=None):

        def is_selected(key):
            return not self.is_ignored(key) and (key_universe is None or key in key_universe)

        for key, _ in self.keys_and_array_keys():
            if is_selected(key):
                control_dir = self.pipeline_work_dir / key
                state_file_path = StateFileTracker.find_state_file_path_if_exists(control_dir)
                path = None if state_file_path is None else state_file_path.path
                yield FrozenTask(key, control_dir), StateFile(key, None, str(self.pipeline_work_dir), path=path)
