"""A minimal job-orchestration DAG runner (Databricks Workflows analogue).

Tasks declare dependencies; the runner topologically orders them, executes with
per-task retries, and records run status — the orchestration/job-workflow layer
the role calls for. Maps to a Databricks Workflow (tasks + depends_on + retries)
defined in resources/workflow.yml.
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Callable


@dataclass
class Task:
    name: str
    run: Callable[[dict], dict]
    depends_on: list[str] = field(default_factory=list)
    max_retries: int = 2


class DagRunner:
    def __init__(self, tasks: list[Task]):
        self.tasks = {t.name: t for t in tasks}

    def _topo_order(self) -> list[str]:
        order, visiting, visited = [], set(), set()

        def visit(n):
            if n in visited:
                return
            if n in visiting:
                raise ValueError(f"cycle detected at {n}")
            visiting.add(n)
            for dep in self.tasks[n].depends_on:
                visit(dep)
            visiting.discard(n)
            visited.add(n)
            order.append(n)

        for name in self.tasks:
            visit(name)
        return order

    def run(self, context: dict) -> dict:
        run_log = []
        for name in self._topo_order():
            task = self.tasks[name]
            # skip if an upstream dependency failed
            failed_deps = [d for d in task.depends_on
                           if any(r["task"] == d and r["status"] == "FAILED" for r in run_log)]
            if failed_deps:
                run_log.append({"task": name, "status": "SKIPPED", "reason": f"upstream failed: {failed_deps}"})
                continue
            status, attempts, err = "FAILED", 0, None
            for attempt in range(1, task.max_retries + 2):
                attempts = attempt
                try:
                    out = task.run(context) or {}
                    context = {**context, **out}
                    status = "SUCCESS"
                    break
                except Exception as e:                        # retry on failure
                    err = str(e)
                    time.sleep(0)
            run_log.append({"task": name, "status": status, "attempts": attempts,
                            **({"error": err} if status == "FAILED" else {})})
        context["_run_log"] = run_log
        context["_all_succeeded"] = all(r["status"] == "SUCCESS" for r in run_log)
        return context
