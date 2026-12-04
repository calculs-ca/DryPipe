# Frozen task set

Most commands start by running the DAG generator, to know which tasks exist. On a large pipeline that can take a
minute, every time, even for a `summary`. Once the generator has yielded all its tasks, and won't yield new
ones, the list of tasks can be frozen:

    drypipe freeze-task-set -pid <pid>

This runs the generator one last time and saves all the task keys it yields in `<pid>/drypipe-frozen-keys.tsv`.
From then on, these commands read the keys from that file instead of running the generator:

* `status`, `list`, `list-keys`, `summary`, `array-summary`, `tail-logs`, `grep-logs`, `status-db`, `report`
* `rewind`, `set-state`, `reset`

These commands don't need `-g` while the task set is frozen.

The state of each task is still read from `.drypipe/`, as always, so the states shown are current. What's
frozen is the list of tasks: a change to the generator code, or to its inputs, isn't seen until the task set
is unfrozen. `drypipe-task-set.rules` still applies: a change to the rules is seen right away, there's no need
to freeze again.

`run` and `prepare` need the generator, they ask what to do (see below). All other commands (`array-submit`,
`rsync-push`, ...) ignore the file and run the generator as usual.

`drypipe-frozen-keys.tsv` is a key list (see [](selecting-tasks.md)), so it can also be used in a selection:
`--where-key @drypipe-frozen-keys.tsv`.

## Reminders

Commands that only read, like `summary`, print this after their output:

    warning: tasks from frozen list <pid>/drypipe-frozen-keys.tsv (delete it to run DAG generator instead)

Commands that change task states (`rewind`, `set-state`, `reset`) print it before doing anything, and ask:

    tasks from frozen list <pid>/drypipe-frozen-keys.tsv, (delete it to run DAG generator instead)
    continue ? [y/N]

`--yes` answers yes, for scripts. When the command isn't run from a terminal, it doesn't ask.

`run` and `prepare` ask before doing anything:

    tasks from frozen list <pid>/drypipe-frozen-keys.tsv, run needs the DAG generator
    (u)nfreeze, (q)uit, (i)gnore the frozen list this time ? [q]

* unfreeze: deletes the file, then runs.
* quit: does nothing, the default.
* ignore: runs the generator as if the file did not exist, the file is kept.

When they aren't run from a terminal (a script, a service), they don't ask: they fail.

## Unfreezing

    drypipe unfreeze-task-set -pid <pid>

This deletes `<pid>/drypipe-frozen-keys.tsv`, and does nothing else. Deleting the file has the same effect.
