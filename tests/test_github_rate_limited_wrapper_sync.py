from __future__ import annotations

import json
import re
import shutil
import subprocess
from pathlib import Path


def test_github_rate_limited_wrapper_has_expected_exports() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    wrapper_path = repo_root / ".github" / "scripts" / "github-rate-limited-wrapper.js"
    fixture_path = repo_root / "tests" / "fixtures" / "github-rate-limited-wrapper.js"

    assert wrapper_path.exists(), "Expected wrapper file to exist"
    assert fixture_path.exists(), "Expected wrapper fixture file to exist"

    wrapper_contents = wrapper_path.read_text(encoding="utf-8")
    fixture_contents = fixture_path.read_text(encoding="utf-8")
    assert "module.exports" in wrapper_contents
    assert "createRateLimitedGithub" in wrapper_contents
    assert "wrapWithRateLimitedGithub" in wrapper_contents
    assert (
        wrapper_contents == fixture_contents
    ), "Wrapper file should stay in sync with the approved fixture"


def test_github_rate_limited_wrapper_fixture_forwards_task_option() -> None:
    # Workflows added a trusted `task` option for token specialization; the
    # approved fixture must carry the same contract as the synced wrapper.
    repo_root = Path(__file__).resolve().parents[1]
    for path in (
        repo_root / ".github" / "scripts" / "github-rate-limited-wrapper.js",
        repo_root / "tests" / "fixtures" / "github-rate-limited-wrapper.js",
    ):
        contents = path.read_text(encoding="utf-8")
        destructure = "const { github, core, env = process.env, task } = options;"

        create_body = _function_body(contents, "createRateLimitedGithub")
        assert destructure in create_body, path
        retry_call = re.search(r"createTokenAwareRetry\(\{(.*?)\}\)", create_body, re.DOTALL)
        assert retry_call, path
        assert re.search(r"\btask\b", retry_call.group(1)), path

        ensure_body = _function_body(contents, "ensureRateLimitWrapped")
        assert destructure in ensure_body, path
        assert "return createRateLimitedGithub({ github, core, env, task });" in ensure_body, path


def _function_body(contents: str, name: str) -> str:
    """Return the source of a top-level function up to the next top-level function."""
    match = re.search(rf"^(?:async )?function {name}\(", contents, re.MULTILINE)
    assert match, f"Function {name} not found"
    following = re.search(r"^(?:async )?function \w+\(", contents[match.end() :], re.MULTILINE)
    end = match.end() + following.start() if following else len(contents)
    return contents[match.start() : end]


def test_github_rate_limited_wrapper_is_single_source_of_truth() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    wrapper_path = repo_root / ".github" / "scripts" / "github-rate-limited-wrapper.js"
    fixture_path = repo_root / "tests" / "fixtures" / "github-rate-limited-wrapper.js"

    expected_paths = {wrapper_path.resolve(), fixture_path.resolve()}
    found_paths = {
        path.resolve()
        for path in repo_root.rglob("github-rate-limited-wrapper.js")
        if ".git" not in path.parts and ".workflows-lib" not in path.parts
    }

    assert (
        found_paths == expected_paths
    ), "Only the wrapper and approved fixture should exist in the repo"


def test_github_rate_limited_wrapper_forwards_task_at_runtime(tmp_path: Path) -> None:
    node_bin = shutil.which("node")
    assert node_bin is not None, "node is required to execute wrapper runtime tests"

    repo_root = Path(__file__).resolve().parents[1]
    retry_stub = (
        "'use strict';\n"
        "const calls = [];\n"
        "module.exports = {\n"
        "  calls,\n"
        "  async createTokenAwareRetry(opts) {\n"
        "    calls.push({\n"
        "      task: opts.task ?? null,\n"
        "      envTag: opts.env?.TEST_TAG ?? null,\n"
        "    });\n"
        "    return {\n"
        "      withRetry: async (fn) => fn(opts.github),\n"
        "      github: opts.github,\n"
        "      tokenRegistry: null,\n"
        "      getTokenSource: () => 'stub',\n"
        "    };\n"
        "  },\n"
        "};\n"
    )
    probe = (
        "const retry = require('./github-api-with-retry.js');\n"
        "const wrapper = require('./github-rate-limited-wrapper.js');\n"
        "(async () => {\n"
        "  const makeClient = () => ({\n"
        "    request: async () => ({}),\n"
        "    hook: {},\n"
        "    rest: { issues: { get: async () => ({ ok: true }) } },\n"
        "  });\n"
        "  const wrapped = await wrapper.createRateLimitedGithub({\n"
        "    github: makeClient(),\n"
        "    env: { TEST_TAG: 'create-env' },\n"
        "    task: 'create-task',\n"
        "  });\n"
        "  await wrapper.ensureRateLimitWrapped({\n"
        "    github: makeClient(),\n"
        "    env: { TEST_TAG: 'ensure-env' },\n"
        "    task: 'ensure-task',\n"
        "  });\n"
        "  await wrapper.createRateLimitedGithub({\n"
        "    github: makeClient(),\n"
        "  });\n"
        "  const reused = await wrapper.ensureRateLimitWrapped({\n"
        "    github: wrapped,\n"
        "    task: 'ignored-when-already-wrapped',\n"
        "  });\n"
        "  if (reused !== wrapped) {\n"
        "    throw new Error('ensureRateLimitWrapped should return already-wrapped client as-is');\n"
        "  }\n"
        "  console.log(JSON.stringify(retry.calls));\n"
        "})().catch((err) => { console.error(err); process.exit(1); });\n"
    )

    expected_calls = [
        {"task": "create-task", "envTag": "create-env"},
        {"task": "ensure-task", "envTag": "ensure-env"},
        {"task": None, "envTag": None},
    ]

    for label, source_path in (
        ("wrapper", repo_root / ".github" / "scripts" / "github-rate-limited-wrapper.js"),
        ("fixture", repo_root / "tests" / "fixtures" / "github-rate-limited-wrapper.js"),
    ):
        sandbox = tmp_path / label
        sandbox.mkdir()
        (sandbox / "github-api-with-retry.js").write_text(retry_stub, encoding="utf-8")
        shutil.copy2(source_path, sandbox / "github-rate-limited-wrapper.js")

        result = subprocess.run(
            [node_bin, "-e", probe],
            cwd=sandbox,
            check=False,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert result.returncode == 0, result.stderr or result.stdout
        assert json.loads(result.stdout.strip()) == expected_calls, label


# Commit-message checklist:
# - [ ] type is accurate (test)
# - [ ] scope is clear (github-scripts)
# - [ ] summary is concise and imperative
