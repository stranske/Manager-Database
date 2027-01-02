"""Run the Gate placeholder and the Gate verdict publisher against one fake status history.

The placeholder can write ``pending`` after the Gate has published its verdict, and it skips forks.
Both cases rely on ``pr-00-gate-fork-status.yml`` (issue #2131).
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import textwrap
from pathlib import Path
from typing import Any

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
WORKFLOWS = REPO_ROOT / ".github" / "workflows"
PENDING = WORKFLOWS / "agents-gate-pending.yml"
GATE = WORKFLOWS / "pr-00-gate.yml"
PUBLISHER = WORKFLOWS / "pr-00-gate-fork-status.yml"

RUNNER_JS = textwrap.dedent(r"""
    const fs = require('fs');
    const path = require('path');
    const input = JSON.parse(fs.readFileSync(0, 'utf8'));
    const AsyncFunction = Object.getPrototypeOf(async () => {}).constructor;
    const fromRepo = (name) => require(name.startsWith('.') ? path.resolve(name) : name);

    const BASE = { id: 1, full_name: 'stranske/Manager-Database', default_branch: 'main' };
    const HEAD = input.fork ? { id: 2, full_name: 'outsider/Manager-Database' } : BASE;
    const SHA = 'a'.repeat(40);
    const URL = 'https://github.com/stranske/Manager-Database/actions/runs/7';
    const pr = {
      number: 5, state: 'open', changed_files: 1,
      head: { sha: SHA, repo: HEAD }, base: { ref: input.base || 'main', repo: BASE },
    };
    const run = {
      id: 7, workflow_id: 9, run_number: 1, run_attempt: 1, name: 'Gate', event: 'pull_request',
      head_sha: SHA, html_url: URL, status: 'completed', conclusion: input.conclusion,
      repository: BASE, head_repository: HEAD, pull_requests: [],
    };

    const history = [];
    let beforeWrite = null;
    const record = (status) => {
      history.unshift({ id: history.length + 1, created_at: new Date().toISOString(), ...status });
      return { data: history[0] };
    };
    const rest = {
      repos: {
        listCommitStatusesForRef: async () => ({ data: [...history] }),
        createCommitStatus: async (status) => {
          const hook = beforeWrite;
          beforeWrite = null;
          if (hook) await hook();
          return record(status);
        },
      },
      actions: {
        getWorkflowRun: async () => ({ data: run }),
        getWorkflow: async () => ({ data: { id: 9, path: '.github/workflows/pr-00-gate.yml' } }),
        listWorkflowRuns: async () => ({
          data: input.superseded ? [{ ...run, id: 8, run_number: 2 }, run] : [run],
        }),
        listJobsForWorkflowRunAttempt: async () => ({ data: input.jobs }),
      },
      pulls: {
        get: async () => ({ data: pr }),
        list: async () => ({ data: [pr] }),
        listFiles: async () => ({ data: [{ filename: 'api/chat.py', status: 'modified' }] }),
      },
    };
    if (input.writeError) {
      rest.repos.createCommitStatus = async () => { throw new Error(input.writeError); };
    }
    const github = { rest, paginate: async (method, params) => (await method(params)).data };
    const core = {
      info() {}, notice() {}, warning() {}, debug() {},
      setFailed(message) { throw new Error(message); },
    };
    const execute = (script, payload) => new AsyncFunction(
      'github', 'context', 'core', 'require', 'console', script,
    )(
      github,
      { repo: { owner: 'stranske', repo: 'Manager-Database' }, sha: SHA, runId: 11, payload },
      core, fromRepo, { log() {}, warn() {}, error() {}, info() {} },
    );

    (async () => {
      if (input.pending) {
        // The Gate publishes after the placeholder has read the history and before it writes.
        beforeWrite = () => execute(input.gate, { pull_request: pr });
        await execute(input.pending, { pull_request: pr });
      }
      const before = history.map((status) => status.state);
      await execute(input.publisher, { workflow_run: run, repository: BASE });
      process.stdout.write(JSON.stringify({ before, after: history }));
    })().catch((error) => { console.error(error); process.exit(1); });
    """)


def _load(path: Path) -> dict[Any, Any]:
    assert path.is_file(), f"{path.name} is missing: nothing publishes the Gate verdict again"
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    assert isinstance(document, dict)
    return document


def _script(path: Path, step_name: str) -> str:
    for job in _load(path)["jobs"].values():
        for step in job.get("steps") or []:
            if step.get("name") == step_name:
                return str(step["with"]["script"])
    raise AssertionError(f"{path.name} no longer defines {step_name!r}")


def _execute(**scenario: Any) -> subprocess.CompletedProcess[str]:
    node = shutil.which("node")
    if node is None:  # pragma: no cover - depends on the host
        message = "node is required to execute the github-script steps"
        if os.environ.get("CI"):
            pytest.fail(message)
        pytest.skip(message)
    scenario["publisher"] = _script(PUBLISHER, "Publish exact-head Gate status")
    return subprocess.run(
        [node, "-e", RUNNER_JS],
        input=json.dumps(scenario),
        cwd=REPO_ROOT,
        env={
            **os.environ,
            "GITHUB_RUN_ATTEMPT": "1",
            "STATE": str(scenario.get("conclusion")),
            "DESCRIPTION": "Python CI verdict",
            "TARGET_URL": "https://github.com/stranske/Manager-Database/actions/runs/7",
        },
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )


def _run(**scenario: Any) -> dict[str, Any]:
    completed = _execute(**scenario)
    assert completed.returncode == 0, completed.stderr
    return dict(json.loads(completed.stdout))


@pytest.mark.parametrize("verdict", ["failure", "success"])
def test_a_verdict_hidden_by_the_placeholder_is_published_again(verdict: str) -> None:
    result = _run(
        fork=False,
        conclusion=verdict,
        jobs=[{"name": "gate-summary", "status": "completed", "conclusion": verdict}],
        pending=_script(PENDING, "Ensure pending Gate / gate when absent"),
        gate=_script(GATE, "Report Gate commit status"),
    )
    assert result["before"] == ["pending", verdict], "the race was not reproduced"
    assert result["after"][0]["state"] == verdict
    assert result["after"][0]["context"] == "Gate / gate"


def test_the_publisher_runs_after_a_placeholder_for_the_same_head() -> None:
    (job,) = _load(PENDING)["jobs"].values()
    placeholder = job["concurrency"]
    publisher = _load(PUBLISHER)["concurrency"]
    assert placeholder["group"].replace("pull_request.head.sha", "HEAD") == publisher[
        "group"
    ].replace("workflow_run.head_sha", "HEAD")
    for queue in (placeholder, publisher):
        assert queue["cancel-in-progress"] is False
        assert queue["queue"] == "max"


def test_the_placeholder_skips_a_base_the_publisher_does_not_serve() -> None:
    (job,) = _load(PENDING)["jobs"].values()
    conditions = [part.strip() for part in job["if"].split("&&")]
    assert (
        "github.event.pull_request.base.ref == github.event.repository.default_branch" in conditions
    )


def test_a_fork_whose_gate_is_held_gets_a_blocking_status() -> None:
    document = _load(PUBLISHER)
    # PyYAML reads a bare `on` key as True. For a held run GitHub sends `requested` only.
    trigger = (document.get("on") or document[True])["workflow_run"]
    assert trigger["workflows"] == [_load(GATE)["name"]]
    assert "requested" in trigger["types"]

    result = _run(fork=True, conclusion="action_required", jobs=[])
    assert result["before"] == []
    (status,) = result["after"]
    assert status["context"] == "Gate / gate"
    assert status["state"] in {"pending", "error", "failure"}


@pytest.mark.parametrize(
    "scenario",
    [
        {"base": "feature/parent", "conclusion": "success"},
        {"base": "feature/parent", "conclusion": "success", "fork": True},
        {"superseded": True, "conclusion": "cancelled"},
    ],
    ids=["stacked", "stacked-fork", "superseded"],
)
def test_a_run_the_publisher_does_not_serve_ends_without_a_failure(
    scenario: dict[str, Any],
) -> None:
    conclusion = scenario["conclusion"]
    jobs = [{"name": "gate-summary", "status": "completed", "conclusion": conclusion}]
    assert _run(jobs=jobs, **scenario)["after"] == []


def test_a_verdict_that_cannot_be_published_still_fails_the_publisher() -> None:
    completed = _execute(
        conclusion="success",
        jobs=[{"name": "gate-summary", "status": "completed", "conclusion": "success"}],
        writeError="status write refused",
    )
    assert completed.returncode != 0
    assert "status write refused" in completed.stderr
