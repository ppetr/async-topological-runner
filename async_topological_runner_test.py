import asyncio
import graphlib
import logging
import pytest
import re
from typing import AsyncIterator, AsyncGenerator, Awaitable, Callable, Coroutine, Iterable, Optional, TypeVar, Tuple
import unittest

import async_topological_runner

T = TypeVar("T")


class TestMain(unittest.IsolatedAsyncioTestCase):

  async def test_run_tasks(self):

    async def run(task: int, deps: dict[int, int]) -> int:
      logging.info("Running %r %s", task, deps)
      return task

    tasks = {0: [1, 2], 1: [2, 3], 2: [], 3: []}
    results = await async_topological_runner.run_tasks_complete(tasks, run)
    self.assertEqual(results, {0: 0, 1: 1, 2: 2, 3: 3})

  async def test_run_tasks_cycle(self):

    async def run(task: int, deps: dict[int, int]) -> int:
      logging.info("Running %r %s", task, deps)
      return task

    tasks = {0: [1, 2], 1: [2], 2: [0]}  #
    with self.assertRaises(graphlib.CycleError):
      await async_topological_runner.run_tasks_complete(tasks, run)

  async def test_handles_exception(self):
    cancelled = set()

    async def run(task: int, deps: dict[int, int]) -> None:
      nonlocal cancelled
      logging.info("Running %r %s", task, deps)
      if task == 1:
        await asyncio.sleep(0)
        raise ValueError(f"Task {task} failed intentionally")
      try:
        await asyncio.sleep(0.1)
      except asyncio.CancelledError:
        cancelled.add(task)
        raise

    tasks = {0: [], 1: [], 2: [1]}
    with pytest.raises(ExceptionGroup) as eg:
      await async_topological_runner.run_tasks_complete(tasks, run)
    assert any(
        isinstance(e, ValueError) and re.search(r"1.*intentionally", e.args[0])
        for e in eg.value.exceptions), str(eg)
    self.assertEqual(
        cancelled, {0},
        f"The independent task 0 should have been run, but cancelled ({eg})")


if __name__ == "__main__":
  pytest.main()
