import asyncio
import collections
import contextlib
import inspect
from graphlib import CycleError, TopologicalSorter
from typing import Any, AsyncIterator, AsyncGenerator, Awaitable, Callable, Coroutine, Iterable, Optional, TypeVar, Tuple

T = TypeVar("T")

_NO_RESULT_SENTINEL = object()


async def run_tasks(
    tasks: dict[T, Iterable[T]],
    runner: Callable[[T, collections.OrderedDict[T, Any]], Awaitable[Any]],
    tg: Optional[asyncio.TaskGroup] = None) -> AsyncIterator[Tuple[T, Any]]:
  """Runs tasks asynchronously, honouring their dependencies.

    Each task is executed using a provided `runner`.

    If no `TaskGroup` is provided, one is created.
    """
  ts = TopologicalSorter(tasks)
  results: dict[T, Any] = {}
  progress = asyncio.Queue()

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
        result = results.get(finished, _NO_RESULT_SENTINEL)
        if result is _NO_RESULT_SENTINEL:
          break  # An exception occurred.
        ts.done(finished)
        yield finished, result


async def run_tasks_complete(
    tasks: dict[T, Iterable[T]],
    runner: Callable[[T, collections.OrderedDict[T, Any]], Awaitable[Any]],
    tg: Optional[asyncio.TaskGroup] = None) -> dict[T, Any]:
  """Runs tasks asynchronously, honouring their dependencies.
   
  See `run_tasks` for details.

  Returns:
    Collected all results from `run_tasks` as a dictionary.
  """
  results: collections.OrderedDict[T, Any] = {}
  async for key, result in run_tasks(tasks, runner, tg):
    results[key] = result
  return results
