# Async Topological Runner

A lightweight, robust Python module for executing interdependent asynchronous
tasks concurrently.

By combining the structural integrity of `graphlib.TopologicalSorter` with the
robust concurrency controls of Python 3.11's `asyncio.TaskGroup`, this runner
guarantees that jobs are executed efficiently, predictably, and safely. Tasks
are scheduled immediately as their dependencies resolve, maximizing throughput
without violating graph constraints.

## Requirements
* **Python 3.11+** (Requires `asyncio.TaskGroup` and `ExceptionGroup`)

## Features
* **Graph-Based Resolution**: Define tasks as a Directed Acyclic Graph (DAG)
  using a standard Python `dict`.
* **Dynamic Concurrency**: Tasks without pending dependencies are spawned
  concurrently.
* **Progressive Yielding**: Stream results as tasks complete via `run_tasks`,
  or await the entire graph resolution using `run_tasks_complete`.
* **Fail-Fast Error Handling**: Unhandled exceptions in any task will
  immediately cancel sibling tasks and propagate an `ExceptionGroup`.
* **Cycle Detection**: Fails synchronously with `graphlib.CycleError` if
  circular dependencies exist.

## Installation
Simply drop `async_topological_runner.py` into your project space. 

## Usage

### Basic Example

Define your dependencies and an async runner callback. The callback will
receive the current task and an `OrderedDict` containing the resolved results
of its dependencies.

```python
import asyncio
import collections
from async_topological_runner import run_tasks_complete

async def my_runner(task: int, deps: collections.OrderedDict) -> str:
    # `deps` contains the results of the tasks this task depends on.
    print(f"Executing Task {task} with resolved dependencies: {deps}")
    await asyncio.sleep(0.1) # Simulate async work
    return f"Result_{task}"

async def main():
    # Define the DAG: dict[Task, Iterable[Dependencies]]
    # Here: 
    # - Task 0 depends on 1 and 2
    # - Task 1 depends on 2 and 3
    # - Task 2 and 3 have no dependencies (will run concurrently first)
    tasks = {
        0: [1, 2],
        1: [2, 3],
        2: [],
        3: []
    }

    results = await run_tasks_complete(tasks, my_runner)
    print("All tasks completed:", results)

if __name__ == "__main__":
    asyncio.run(main())
```

### Streaming Results

If you need to process task results as soon as they become available (e.g.,
streaming status updates to a UI or passing metrics to a Prometheus endpoint),
use the async generator `run_tasks`:

```python
import asyncio
from async_topological_runner import run_tasks

async def main():
    tasks = { 'A': ['B'], 'B': [] }
    
    async for task_id, result in run_tasks(tasks, my_runner):
        print(f"Just finished: {task_id} -> {result}")
```

## Error Handling

This runner utilizes `asyncio.TaskGroup`. If a task fails and raises an exception:

1. The exception is caught by the `TaskGroup`.
2. All other currently executing tasks are safely cancelled via
   `asyncio.CancelledError`.
3. The generator terminates.
4. An `ExceptionGroup` is raised back to the caller, containing the original
   failure.

## Testing

The behavior is fully covered by standard unit tests. You can run the test
suite via `pytest`:

```bash
pytest async_topological_runner_test.py
```
