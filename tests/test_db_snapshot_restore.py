import datetime as dt
import json
import re
import subprocess

import pytest
import yaml  # type: ignore[import-untyped]

from scripts import db_snapshot_restore

SNAPSHOT_URI = "s3://manager-db-backups/prod/manager-database-20260611T051500Z.dump"


def test_backup_plan_masks_credentials_and_uses_encrypted_snapshot():
    plan = db_snapshot_restore.build_backup_plan(
        database_url="postgresql://manager:secret@db.internal:5432/manager",
        bucket_uri="s3://manager-db-backups/prod",
        kms_key_id="alias/manager-db",
        now=dt.datetime(2026, 6, 11, 5, 15, tzinfo=dt.UTC),
    )

    assert (
        plan.snapshot_uri == "s3://manager-db-backups/prod/manager-database-20260611T051500Z.dump"
    )
    assert plan.database_url == "postgresql://***:***@db.internal:5432/manager"
    assert plan.encrypted is True
    assert "--format=custom" in plan.commands[0]
    assert "--sse" in plan.commands[1]
    assert "aws:kms" in plan.commands[1]
    assert "secret" not in json.dumps(plan.commands)


def test_backup_dry_run_does_not_execute_clients(monkeypatch, capsys):
    calls: list[list[str]] = []
    monkeypatch.setenv("DB_SNAPSHOT_DATABASE_URL", "postgresql://user:pw@db:5432/manager")
    monkeypatch.setenv("DB_SNAPSHOT_S3_URI", "s3://manager-db-backups/prod")
    monkeypatch.setattr(subprocess, "run", lambda command, **_: calls.append(command))

    assert db_snapshot_restore.main(["backup", "--dry-run"]) == 0

    output = json.loads(capsys.readouterr().out)
    assert output["action"] == "backup"
    assert output["database_url"] == "postgresql://***:***@db:5432/manager"
    assert output["snapshot_uri"].startswith("s3://manager-db-backups/prod/manager-database-")
    assert calls == []


def test_restore_dry_run_plans_pg_restore_without_clients(monkeypatch, capsys):
    calls: list[list[str]] = []
    monkeypatch.setenv("DB_RESTORE_DATABASE_URL", "postgresql://restore:pw@db:5432/restore")
    monkeypatch.setattr(subprocess, "run", lambda command, **_: calls.append(command))

    assert (
        db_snapshot_restore.main(
            [
                "restore",
                "--snapshot-uri",
                "s3://manager-db-backups/prod/manager-database-20260611T051500Z.dump",
                "--dry-run",
            ]
        )
        == 0
    )

    output = json.loads(capsys.readouterr().out)
    assert output["action"] == "restore"
    assert output["commands"][1][0] == "pg_restore"
    assert "--clean" in output["commands"][1]
    assert calls == []


def test_backup_requires_bucket_uri(monkeypatch):
    monkeypatch.setenv("DB_SNAPSHOT_DATABASE_URL", "postgresql://user:pw@db:5432/manager")
    monkeypatch.delenv("DB_SNAPSHOT_S3_URI", raising=False)

    with pytest.raises(SystemExit, match="DB_SNAPSHOT_S3_URI"):
        db_snapshot_restore.main(["backup", "--dry-run"])


def test_backup_dry_run_uses_db_url_when_snapshot_env_unset(monkeypatch, capsys):
    calls: list[list[str]] = []
    monkeypatch.delenv("DB_SNAPSHOT_DATABASE_URL", raising=False)
    monkeypatch.setenv("DB_URL", "postgresql://user:pw@db:5432/manager")
    monkeypatch.setenv("DB_SNAPSHOT_S3_URI", "s3://manager-db-backups/prod")
    monkeypatch.setattr(subprocess, "run", lambda command, **_: calls.append(command))

    assert db_snapshot_restore.main(["backup", "--dry-run"]) == 0

    output = json.loads(capsys.readouterr().out)
    assert output["action"] == "backup"
    assert output["database_url"] == "postgresql://***:***@db:5432/manager"
    assert calls == []


def test_restore_rejects_only_db_url_without_subprocess(monkeypatch):
    calls: list[list[str]] = []
    monkeypatch.setenv("DB_URL", "postgresql://app:pw@db:5432/manager")
    monkeypatch.delenv("DB_RESTORE_DATABASE_URL", raising=False)
    monkeypatch.setattr(subprocess, "run", lambda command, **_: calls.append(command))
    restore_args = ["restore", "--snapshot-uri", SNAPSHOT_URI]

    with pytest.raises(SystemExit, match="DB_RESTORE_DATABASE_URL is required"):
        db_snapshot_restore.main([*restore_args, "--dry-run"])
    assert calls == []

    with pytest.raises(SystemExit, match="DB_RESTORE_DATABASE_URL is required"):
        db_snapshot_restore.main(restore_args)
    assert calls == []


def test_restore_rejects_blank_restore_env_without_subprocess(monkeypatch):
    calls: list[list[str]] = []
    monkeypatch.setenv("DB_RESTORE_DATABASE_URL", "   ")
    monkeypatch.setattr(subprocess, "run", lambda command, **_: calls.append(command))
    restore_args = ["restore", "--snapshot-uri", SNAPSHOT_URI]

    with pytest.raises(SystemExit, match="DB_RESTORE_DATABASE_URL is required"):
        db_snapshot_restore.main([*restore_args, "--dry-run"])
    assert calls == []

    with pytest.raises(SystemExit, match="DB_RESTORE_DATABASE_URL is required"):
        db_snapshot_restore.main(restore_args)
    assert calls == []


def test_explicit_restore_database_url_wins_over_db_url(monkeypatch, capsys):
    calls: list[list[str]] = []
    monkeypatch.setenv("DB_RESTORE_DATABASE_URL", "postgresql://restore:pw@db:5432/restore")
    monkeypatch.setenv("DB_URL", "postgresql://app:pw@db:5432/manager")
    monkeypatch.setattr(subprocess, "run", lambda command, **_: calls.append(command))

    assert (
        db_snapshot_restore.main(
            ["restore", "--snapshot-uri", SNAPSHOT_URI, "--dry-run"],
        )
        == 0
    )

    output = json.loads(capsys.readouterr().out)
    assert output["database_url"] == "postgresql://***:***@db:5432/restore"
    assert calls == []


def test_restore_honors_custom_database_url_env(monkeypatch, capsys):
    calls: list[list[str]] = []
    monkeypatch.setenv("CUSTOM_RESTORE_DATABASE_URL", "postgresql://custom:pw@db:5432/custom")
    monkeypatch.setattr(subprocess, "run", lambda command, **_: calls.append(command))

    assert (
        db_snapshot_restore.main(
            [
                "restore",
                "--snapshot-uri",
                SNAPSHOT_URI,
                "--database-url-env",
                "CUSTOM_RESTORE_DATABASE_URL",
                "--dry-run",
            ]
        )
        == 0
    )

    output = json.loads(capsys.readouterr().out)
    assert output["database_url"] == "postgresql://***:***@db:5432/custom"
    assert calls == []


def test_restore_requires_custom_database_url_env_when_unset(monkeypatch):
    calls: list[list[str]] = []
    monkeypatch.delenv("CUSTOM_RESTORE_DATABASE_URL", raising=False)
    monkeypatch.setattr(subprocess, "run", lambda command, **_: calls.append(command))
    restore_args = [
        "restore",
        "--snapshot-uri",
        SNAPSHOT_URI,
        "--database-url-env",
        "CUSTOM_RESTORE_DATABASE_URL",
    ]

    with pytest.raises(SystemExit, match="CUSTOM_RESTORE_DATABASE_URL is required"):
        db_snapshot_restore.main([*restore_args, "--dry-run"])
    assert calls == []


def _load_snapshot_workflow() -> dict:
    with open(".github/workflows/database-snapshot.yml", encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def _eval_workflow_if(expr: str, *, event_name: str, dry_run: bool | None) -> bool:
    """Evaluate a GitHub Actions job `if:` expression for snapshot trigger paths."""
    body = expr.strip()
    if body.startswith("${{") and body.endswith("}}"):
        body = body[3:-2].strip()

    token_re = re.compile(r"\s*(?:(&&|\|\||==|!=|\(|\)|!)|'([^']*)'|([A-Za-z_][A-Za-z0-9_.]*))")
    tokens: list[tuple[str, str]] = []
    pos = 0
    while pos < len(body):
        match = token_re.match(body, pos)
        if not match:
            raise AssertionError(f"Unsupported token in workflow expression: {body[pos:]!r}")
        op, string_lit, ident = match.groups()
        if op is not None:
            tokens.append(("OP", op))
        elif string_lit is not None:
            tokens.append(("STR", string_lit))
        else:
            tokens.append(("IDENT", ident))
        pos = match.end()

    index = 0

    def peek() -> tuple[str, str] | None:
        return tokens[index] if index < len(tokens) else None

    def consume() -> tuple[str, str]:
        nonlocal index
        tok = tokens[index]
        index += 1
        return tok

    def parse_or() -> object:
        left = parse_and()
        while peek() == ("OP", "||"):
            consume()
            right = parse_and()
            left = bool(left) or bool(right)
        return left

    def parse_and() -> object:
        left = parse_not()
        while peek() == ("OP", "&&"):
            consume()
            right = parse_not()
            left = bool(left) and bool(right)
        return left

    def parse_not() -> object:
        if peek() == ("OP", "!"):
            consume()
            return not bool(parse_not())
        return parse_cmp()

    def parse_cmp() -> object:
        left = parse_atom()
        if peek() in {("OP", "=="), ("OP", "!=")}:
            _, op = consume()
            right = parse_atom()
            return left == right if op == "==" else left != right
        return left

    def parse_atom() -> object:
        tok = consume()
        if tok == ("OP", "("):
            val = parse_or()
            assert consume() == ("OP", ")")
            return val
        if tok[0] == "STR":
            return tok[1]
        if tok[0] == "IDENT":
            if tok[1] == "github.event_name":
                return event_name
            if tok[1] == "inputs.dry_run":
                return bool(dry_run)
            if tok[1] == "true":
                return True
            if tok[1] == "false":
                return False
        raise AssertionError(f"Unsupported atom in workflow expression: {tok!r}")

    result = bool(parse_or())
    assert index == len(tokens), f"Unconsumed tokens: {tokens[index:]!r}"
    return result


def test_database_snapshot_workflow_runs_dry_run_and_conditional_live_backup():
    workflow = _load_snapshot_workflow()
    triggers = workflow[True]
    jobs = workflow["jobs"]
    dry_run_job = jobs["postgres-snapshot-dry-run"]
    live_job = jobs["postgres-snapshot"]

    assert triggers["schedule"] == [{"cron": "15 5 * * *"}]
    dry_run_input = triggers["workflow_dispatch"]["inputs"]["dry_run"]
    assert dry_run_input["type"] == "boolean"
    assert dry_run_input["default"] is True

    # Workflow-level permissions must remain minimal; id-token: write belongs only on the live job.
    assert workflow["permissions"] == {"contents": "read"}
    assert dry_run_job["permissions"] == {"contents": "read"}
    assert "id-token" not in dry_run_job["permissions"]
    assert live_job["permissions"] == {"contents": "read", "id-token": "write"}

    # Route schedule, manual live (dry_run=false), and manual dry-run (dry_run=true) cleanly.
    paths = [
        ("schedule", None, False, True),
        ("workflow_dispatch", False, False, True),
        ("workflow_dispatch", True, True, False),
    ]
    for event_name, dry_run, expect_dry_run, expect_live in paths:
        assert (
            _eval_workflow_if(dry_run_job["if"], event_name=event_name, dry_run=dry_run)
            is expect_dry_run
        )
        assert (
            _eval_workflow_if(live_job["if"], event_name=event_name, dry_run=dry_run) is expect_live
        )

    # Manual dry-run job stays credential-free: no secrets, no role assumption, no live validation,
    # and no live upload.
    dry_run_yaml = yaml.safe_dump(dry_run_job)
    assert "secrets." not in dry_run_yaml
    assert "configure-aws-credentials" not in dry_run_yaml
    assert not any(
        step.get("name") == "Validate live snapshot configuration" for step in dry_run_job["steps"]
    )
    assert any(
        step.get("run") == "python scripts/db_snapshot_restore.py backup --dry-run"
        for step in dry_run_job["steps"]
    )
    assert not any(
        step.get("run") == "python scripts/db_snapshot_restore.py backup"
        for step in dry_run_job["steps"]
    )

    # Live job wires required settings and optional KMS, validates before auth/backup, and cannot
    # silently skip validation, OIDC role assumption, or backup.
    live_env = live_job["env"]
    assert live_env["DB_SNAPSHOT_DATABASE_URL"] == "${{ secrets.DB_SNAPSHOT_DATABASE_URL }}"
    assert live_env["DB_SNAPSHOT_S3_URI"] == "${{ secrets.DB_SNAPSHOT_S3_URI }}"
    assert live_env["DB_SNAPSHOT_AWS_ROLE_ARN"] == "${{ secrets.DB_SNAPSHOT_AWS_ROLE_ARN }}"
    assert "secrets.DB_SNAPSHOT_AWS_REGION" in live_env["DB_SNAPSHOT_AWS_REGION"]
    assert live_env["DB_SNAPSHOT_KMS_KEY_ID"] == "${{ secrets.DB_SNAPSHOT_KMS_KEY_ID }}"

    live_steps = live_job["steps"]
    validate_step = next(
        step for step in live_steps if step.get("name") == "Validate live snapshot configuration"
    )
    aws_step = next(
        step
        for step in live_steps
        if step.get("uses", "").startswith("aws-actions/configure-aws-credentials@")
    )
    live_step = next(
        step for step in live_steps if step.get("name") == "Run encrypted Postgres snapshot"
    )

    for critical_step in (validate_step, aws_step, live_step):
        assert "if" not in critical_step
        assert critical_step.get("continue-on-error") is not True

    assert (
        live_steps.index(validate_step) < live_steps.index(aws_step) < live_steps.index(live_step)
    )
    assert re.fullmatch(r"aws-actions/configure-aws-credentials@[0-9a-f]{40}", aws_step["uses"])
    assert aws_step["with"]["role-to-assume"] == "${{ env.DB_SNAPSHOT_AWS_ROLE_ARN }}"
    assert aws_step["with"]["aws-region"] == "${{ env.DB_SNAPSHOT_AWS_REGION }}"
    assert aws_step["with"]["mask-aws-account-id"] is True
    assert live_step["run"] == "python scripts/db_snapshot_restore.py backup"


@pytest.mark.parametrize(
    ("event_name", "dry_run"),
    [
        ("schedule", None),
        ("workflow_dispatch", False),
    ],
)
@pytest.mark.parametrize(
    "missing_var",
    [
        "DB_SNAPSHOT_DATABASE_URL",
        "DB_SNAPSHOT_S3_URI",
        "DB_SNAPSHOT_AWS_ROLE_ARN",
        "DB_SNAPSHOT_AWS_REGION",
    ],
)
def test_database_snapshot_live_validation_fails_with_setting_names_only(
    event_name: str,
    dry_run: bool | None,
    missing_var: str,
):
    workflow = _load_snapshot_workflow()
    live_job = workflow["jobs"]["postgres-snapshot"]
    assert _eval_workflow_if(live_job["if"], event_name=event_name, dry_run=dry_run) is True

    steps = live_job["steps"]
    validate_step = next(
        step for step in steps if step.get("name") == "Validate live snapshot configuration"
    )
    aws_step = next(
        step
        for step in steps
        if step.get("uses", "").startswith("aws-actions/configure-aws-credentials@")
    )
    backup_step = next(
        step for step in steps if step.get("name") == "Run encrypted Postgres snapshot"
    )
    assert steps.index(validate_step) < steps.index(aws_step) < steps.index(backup_step)

    sentinel_env = {
        "PATH": "/usr/bin:/bin",
        "DB_SNAPSHOT_DATABASE_URL": "postgresql://snapuser:super-secret-pw@db.internal:5432/mgr",
        "DB_SNAPSHOT_S3_URI": "s3://sentinel-backup-bucket/prod-secret-prefix",
        "DB_SNAPSHOT_AWS_ROLE_ARN": "arn:aws:iam::123456789012:role/sentinel-snapshot-role",
        "DB_SNAPSHOT_AWS_REGION": "us-east-1",
        "DB_SNAPSHOT_KMS_KEY_ID": "alias/sentinel-kms-key",
    }
    sentinel_values = [
        "super-secret-pw",
        "snapuser",
        "sentinel-backup-bucket",
        "prod-secret-prefix",
        "123456789012",
        "sentinel-snapshot-role",
        "us-east-1",
        "sentinel-kms-key",
    ]

    for blank_value in (None, "", "   \t  "):
        env = dict(sentinel_env)
        if blank_value is None:
            env.pop(missing_var)
        else:
            env[missing_var] = blank_value

        proc = subprocess.run(
            ["bash", "-eo", "pipefail", "-c", validate_step["run"]],
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode != 0
        combined = proc.stdout + proc.stderr
        assert missing_var in combined
        assert "DB_SNAPSHOT_KMS_KEY_ID" not in combined
        for secret_value in sentinel_values:
            assert secret_value not in combined


def test_database_snapshot_live_validation_reports_all_missing_and_allows_optional_kms():
    workflow = _load_snapshot_workflow()
    live_job = workflow["jobs"]["postgres-snapshot"]
    validate_step = next(
        step
        for step in live_job["steps"]
        if step.get("name") == "Validate live snapshot configuration"
    )

    # All required settings missing: fails and reports every required name, never KMS.
    missing_all = subprocess.run(
        ["bash", "-eo", "pipefail", "-c", validate_step["run"]],
        env={"PATH": "/usr/bin:/bin"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert missing_all.returncode != 0
    for required_var in (
        "DB_SNAPSHOT_DATABASE_URL",
        "DB_SNAPSHOT_S3_URI",
        "DB_SNAPSHOT_AWS_ROLE_ARN",
        "DB_SNAPSHOT_AWS_REGION",
    ):
        assert required_var in missing_all.stderr
    assert "DB_SNAPSHOT_KMS_KEY_ID" not in missing_all.stderr

    # All required settings present, KMS unset: succeeds.
    without_kms = subprocess.run(
        ["bash", "-eo", "pipefail", "-c", validate_step["run"]],
        env={
            "PATH": "/usr/bin:/bin",
            "DB_SNAPSHOT_DATABASE_URL": "postgresql://snap:pw@db.internal:5432/mgr",
            "DB_SNAPSHOT_S3_URI": "s3://manager-db-backups/prod",
            "DB_SNAPSHOT_AWS_ROLE_ARN": "arn:aws:iam::123456789012:role/manager-db-snapshot",
            "DB_SNAPSHOT_AWS_REGION": "us-east-1",
        },
        capture_output=True,
        text=True,
        check=False,
    )
    assert without_kms.returncode == 0
    assert without_kms.stdout == ""
    assert without_kms.stderr == ""


def test_database_snapshot_workflow_installs_verified_clients_before_dry_run():
    workflow = _load_snapshot_workflow()
    workflow_env = workflow["env"]
    assert re.fullmatch(r"2\.\d+\.\d+", workflow_env["AWS_CLI_VERSION"])
    assert re.fullmatch(r"[0-9a-f]{64}", workflow_env["AWS_CLI_SHA256"])

    for job_name, target_cmd in (
        ("postgres-snapshot-dry-run", "backup --dry-run"),
        ("postgres-snapshot", "scripts/db_snapshot_restore.py backup"),
    ):
        steps = workflow["jobs"][job_name]["steps"]
        install = next(step for step in steps if step.get("name") == "Install backup clients")
        version = next(
            step for step in steps if step.get("name") == "Verify backup client versions"
        )
        target = next(step for step in steps if target_cmd in step.get("run", ""))

        assert not re.search(r"apt-get install[^\n]*\bawscli\b", install["run"])
        assert "apt-get install -y postgresql-client" in install["run"]
        assert (
            "https://awscli.amazonaws.com/awscli-exe-linux-x86_64-${AWS_CLI_VERSION}.zip"
            in install["run"]
        )
        assert "sha256sum --check" in install["run"]
        assert install["run"].index("sha256sum --check") < install["run"].index("/aws/install")
        assert 'echo "$RUNNER_TEMP/aws-cli-bin" >> "$GITHUB_PATH"' in install["run"]
        assert "aws --version" in version["run"]
        assert '"aws-cli/${AWS_CLI_VERSION} "' in version["run"]
        assert "pg_dump --version" in version["run"]
        assert steps.index(install) < steps.index(version) < steps.index(target)

    dry_run_steps = workflow["jobs"]["postgres-snapshot-dry-run"]["steps"]
    isolation = next(
        step for step in dry_run_steps if step.get("name") == "Verify dry-run credential isolation"
    )
    dry_run = next(step for step in dry_run_steps if "backup --dry-run" in step.get("run", ""))
    assert dry_run_steps.index(isolation) < dry_run_steps.index(dry_run)
    for name in (
        "DB_SNAPSHOT_DATABASE_URL",
        "DB_SNAPSHOT_S3_URI",
        "DB_SNAPSHOT_AWS_ROLE_ARN",
        "DB_SNAPSHOT_AWS_REGION",
        "DB_SNAPSHOT_KMS_KEY_ID",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
        "AWS_ROLE_ARN",
        "AWS_WEB_IDENTITY_TOKEN_FILE",
    ):
        assert f'test -z "${{{name}:-}}"' in isolation["run"]

    clean_isolation = subprocess.run(
        ["bash", "-eo", "pipefail", "-c", isolation["run"]],
        env={"PATH": "/usr/bin:/bin"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert clean_isolation.returncode == 0

    leaked_isolation = subprocess.run(
        ["bash", "-eo", "pipefail", "-c", isolation["run"]],
        env={"PATH": "/usr/bin:/bin", "DB_SNAPSHOT_AWS_ROLE_ARN": "arn:aws:iam::123:role/leaked"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert leaked_isolation.returncode != 0
