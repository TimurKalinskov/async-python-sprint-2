# A file-backed job scheduler in Python

This project explores what happens between submitting a Python function and deciding that its work is complete. A `Job` describes a callable, its inputs, its dependencies and the conditions for running it. A `Scheduler` assigns an ID, saves the job on disk and decides which queued jobs to try on each pass.

The distinction matters when a task has to wait. A job scheduled for tomorrow occupies an active slot today. A failed job frees its slot once the scheduler has processed the result. A job on the overflow list waits until a slot opens.

## Run a small example

Use **Python 3.10 or later on Linux**. Python 3.10 or 3.11 on Linux with the `fork` multiprocessing start method is the most straightforward environment for the background demo. The runtime uses only the standard library. On native Windows, importing [job.py](job.py) fails because it installs a `SIGALRM` handler. Use a Linux environment such as WSL.

Start in a fresh, writable checkout. The following example makes no network requests and runs one scheduled job synchronously. Save it as `demo.py` beside [scheduler.py](scheduler.py) and run `python demo.py`.

```python
from job import Job
from scheduler import Scheduler


def subtotal(items):
    return sum(items)


def add_shipping(amount, shipping):
    return amount + shipping


if __name__ == "__main__":
    prices = Job(subtotal, args=[[12, 8]], return_arg="amount")
    total = Job(add_shipping, kwargs={"shipping": 3}, dependencies=[prices])
    scheduler = Scheduler(pool_size=2)
    scheduler.schedule(total)
    print(scheduler.run(total.uid))
```

Expected output is `(23, 1)`. The dependency returns 20. Its `return_arg` puts that value in the keyword argument `amount` for the next function. The scheduler removes the completed job file. Keep functions at module scope so `pickle` can locate them.

## Job execution rules

| Input | Effect |
| --- | --- |
| `func`, `args`, `kwargs` | Call the function with positional and keyword arguments. |
| `start_at` | A local timestamp such as `20-12-2099 15:10:00`. The job waits until the current time is later than that timestamp. An empty string allows an immediate run. |
| `tries` | Total attempts, including the first. The default is one. Retries have no delay between them. |
| `max_working_time` | Alarm in whole seconds for an attempt. Zero disables the timer. The process has one alarm, so a nested job can reset its parent's timer. |
| `dependencies` | Run the listed jobs in order before the main callable. Retrying the parent can repeat their side effects. |
| `return_arg` | Pass a dependency's result to the next step under this keyword. Only the latest named result moves forward. |

`Job.run()` returns `(value, 1)` for success, `(None, 0)` for a future start and `None` after unsuccessful attempts. Thus a function that returns nothing can still succeed with `(None, 1)`. A dependency that cannot run yet follows the parent's retry path and can exhaust its attempts.

## How the queue moves

[Scheduler.schedule](scheduler.py) writes a UUID-named pickle under `tasks/`. It also appends a row to one of two semicolon-delimited files. Rows contain the ID, start time, function name, dependency IDs and status.

| File | Role |
| --- | --- |
| `statuses.txt` | Active jobs, including those waiting for their start time |
| `waiting_tasks.txt` | Overflow jobs in arrival order |
| `tasks.log` | Per-function results, timeouts and exceptions |
| `scheduler.log` | Enqueue, execution and shutdown events |

`start()` launches one child process. Two generators coordinate the pass over active rows and the loading of each job. **`pool_size` limits active records, not parallel workers.** The child executes callables sequentially. Once a job finishes or fails, the scheduler removes its file and promotes the first overflow entry. `stop()` sends a queue signal and waits up to ten seconds for the child. An in-progress pass can continue.

## Exercise the project

```sh
python -m unittest -v tests
python main.py
```

[tests.py](tests.py) covers delayed execution, timeouts, retries, dependencies, task files, running the scheduler and running one UUID. [main.py](main.py) also exercises stop and restart, a deliberately failing task and a slow function. It fetches sample users from JSONPlaceholder and manipulates files under `example_data/`. Run it in a disposable checkout because the filesystem example removes files in that directory.

## Current limitations

- Load only trusted task files. Deserializing a pickle can execute Python code. Keep the queue directory private to the local demonstration.
- File updates have no locking or atomic transaction across the pickle and status files. A restart can leave stale entries, and a new scheduler initializes its active count to zero.
- The background loop polls continuously. A future job can occupy a slot and consume CPU. The stop queue is shared at class level, so separate schedulers can interfere.
- A practical next iteration would rebuild state on startup, sleep until the next due job, and distinguish retries that are safe to repeat from actions such as writing a file.

[Original Sprint 2 assignment in Russian](https://github.com/TimurKalinskov/async-python-sprint-2/blob/2297ee56fed2a67782b52e81c040f4fee40a080b/README.md)
