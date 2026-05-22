# Copyright 2026 Petr <petr.mvd+git@gmail.com>
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import asyncio
import collections
import contextlib
import enum
import inspect
from graphlib import CycleError, TopologicalSorter
from typing import Any, AsyncIterator, AsyncGenerator, Awaitable, Callable, Coroutine, Iterable, Optional, TypeVar, Tuple

R = TypeVar("R")
T = TypeVar("T")

class _NoResultSentinel(enum.Enum):
  _SENTINEL = 0


async def run_tasks(
    tasks: dict[T, Iterable[T]],
    runner: Callable[[T, collections.OrderedDict[T, R]], Awaitable[R]],
    tg: Optional[asyncio.TaskGroup] = None) -> AsyncIterator[Tuple[T, R]]:
  """
  Executes tasks asynchronously while strictly honoring their topological dependencies.

  This generator yields `(task, result)` tuples progressively as each task
  completes. It utilizes `graphlib.TopologicalSorter` to traverse the Directed
  Acyclic Graph (DAG) and schedules a task only when all its declared
  dependencies have successfully resolved. Concurrency is managed via
  `asyncio.TaskGroup`.

  Args:
    tasks: A dictionary representing the task DAG. Keys are the tasks
      themselves (of type `T`), and values are iterables of the tasks they
      immediately depend on.
    runner: An asynchronous callback invoked to process each task. It must accept:
      - The current `task` to execute.
      - An `OrderedDict` mapping the task's resolved dependencies to their
        computed results.
    tg: An optional pre-existing `asyncio.TaskGroup`. If omitted, a new
      `TaskGroup` is instantiated and managed within the lifecycle of this
      generator.

  Yields:
    A tuple containing the completed task and its corresponding result returned
    by `runner`.

  Raises:
    graphlib.CycleError: If the provided `tasks` dependency graph contains
      circular references.
    ExceptionGroup: If any task execution fails. The underlying `TaskGroup`
      will proactively cancel all other running tasks, and the generator will
      terminate, raising the grouped exceptions.
  """
  ts = TopologicalSorter(tasks)
  results: dict[T, R] = {}
  progress: asyncio.Queue[T] = asyncio.Queue()

  async def spawn(task: T):
    try:
      results[task] = await runner(
          task, collections.OrderedDict([(d, results[d]) for d in tasks[task]]))
    finally:
      await progress.put(task)

  ts.prepare()
  async with contextlib.AsyncExitStack() as stack:
    if tg is None:
      tg = await stack.enter_async_context(asyncio.TaskGroup())
    while ts.is_active():
      ready = ts.get_ready()
      if ready:
        for task in ready:
          tg.create_task(spawn(task))
      else:
        finished = await progress.get()
        result = results.get(finished, _NoResultSentinel._SENTINEL)
        if result is _NoResultSentinel._SENTINEL:
          break  # An exception occurred.
        ts.done(finished)
        yield finished, result


async def run_tasks_complete(
    tasks: dict[T, Iterable[T]],
    runner: Callable[[T, collections.OrderedDict[T, R]], Awaitable[R]],
    tg: Optional[asyncio.TaskGroup] = None) -> dict[T, R]:
  """
  Executes a DAG of tasks asynchronously and collects all results into a single
  dictionary.

  This is a convenience wrapper around `run_tasks` that consumes the entire
  asynchronous iterator before returning. It guarantees that if the function
  returns successfully, every task in the graph has been evaluated.

  Args:
    tasks: A dictionary mapping tasks to an iterable of their direct dependencies.
    runner: An asynchronous callable responsible for executing individual tasks.
    tg: An optional `asyncio.TaskGroup` for managing concurrent execution.

  Returns:
    A dictionary mapping each task to its computed result.

  Raises:
    graphlib.CycleError: If the `tasks` graph contains a cycle.
    ExceptionGroup: If execution is aborted due to a failure in one or more tasks.
  """
  results: collections.OrderedDict[T, R] = collections.OrderedDict()
  async for key, result in run_tasks(tasks, runner, tg):
    results[key] = result
  return results
