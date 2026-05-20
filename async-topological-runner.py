import asyncio
import collections
import contextlib
import inspect
from graphlib import CycleError, TopologicalSorter
from typing import Any, AsyncIterator, AsyncGenerator, Awaitable, Callable, Coroutine, Iterable, Optional, TypeVar, Tuple

T = TypeVar("T")

_NO_RESULT_SENTINEL = object()


async def run_tasks_ts(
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
        continue


async def run_tasks_custom(
    tasks: dict[T, Iterable[T]],
    runner: Callable[[T, collections.OrderedDict[T, Any]], Awaitable[Any]],
    tg: Optional[asyncio.TaskGroup] = None) -> dict[T, Any]:
  """Runs tasks asynchronously, honouring their dependencies.

    Each task is executed using a provided `runner`.

    If no `TaskGroup` is provided, one is created.
    """
  results: dict[T, asyncio.Task[Any]] = {}

  async def spawn(task: T):
    return await runner(
        task,
        collections.OrderedDict([(d, await results[d]) for d in tasks[task]]))

  async with contextlib.AsyncExitStack() as stack:
    if tg is None:
      tg = await stack.enter_async_context(asyncio.TaskGroup())
    queue = collections.OrderedDict(
        (t, i) for (i, t) in enumerate(tasks.keys()))
    while queue:
      task = next(reversed(queue))
      if task in results:
        queue.popitem()
        continue
      recurse: bool = False
      for d in tasks[task]:
        running = queue.get(d)
        if running is not None:
          queue[d] = len(queue)
          raise CycleError(f"Dependency cycle: {list(queue.keys())[running:]}")
        elif d not in results:
          queue[d] = len(queue)
          recurse = True
      # print(task, tasks[task], recurse)
      if recurse:
        continue
      queue.popitem()
      results[task] = tg.create_task(spawn(task))
  return {task: await results[task] for task in tasks.keys()}


async def run_tasks_complete(
    tasks: dict[T, Iterable[T]],
    runner: Callable[[T, collections.OrderedDict[T, Any]], Awaitable[Any]],
    tg: Optional[asyncio.TaskGroup] = None) -> dict[T, Any]:
  results: collections.OrderedDict[T, Any] = {}
  async for key, result in run_tasks_ts(tasks, runner, tg):
    results[key] = result
  return results


async def main():

  async def run(task: int, deps: dict[int, int]) -> int:
    print("Running:", task, deps)
    return task

  #async for key, result in run_tasks_ts({0: [1,2], 1: [2,3], 2: [], 3: []}, run):
  #  print(key, result)
  print(await run_tasks_complete({0: [1, 2], 1: [2, 3], 2: [], 3: []}, run))


if __name__ == "__main__":
  asyncio.run(main())
