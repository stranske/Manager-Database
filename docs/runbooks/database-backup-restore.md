# Database Backup And Restore Runbook

Manager-Database stores the production data plane in Postgres. Nightly snapshots
must be written to an encrypted object-store bucket and restore steps must be
validated before any deployment is considered recoverable.

## Snapshot Contract

- Cadence: nightly at 05:15 UTC via `.github/workflows/database-snapshot.yml`.
- Source: `DB_SNAPSHOT_DATABASE_URL`, falling back to `DB_URL` for local runs.
- Destination: `DB_SNAPSHOT_S3_URI`, for example `s3://manager-db-backups/prod`.
- Encryption: `aws s3 cp` uses `--sse aws:kms` when
  `DB_SNAPSHOT_KMS_KEY_ID` is set, otherwise `--sse AES256`.
- Format: `pg_dump --format=custom --no-owner --no-privileges`.
- Retention target: 35 days unless the bucket lifecycle policy is stricter.

The workflow splits manual dry runs and live backups into separate jobs so
permissions and secrets stay strictly isolated:

- **Manual dry run (`postgres-snapshot-dry-run`)**: Manual dispatch defaults to
  `dry_run=true`. Only the credential-free dry-run job runs (`permissions:
  contents: read`, no `id-token: write`, no snapshot secrets, no AWS role
  assumption, and no upload); the live `postgres-snapshot` job is skipped.
- **Live backup (`postgres-snapshot`)**: Scheduled runs (`05:15 UTC`) and
  manual dispatches with `dry_run=false` run only the live job (`permissions:
  contents: read` and `id-token: write`). Before assuming an AWS role or
  running the backup, the live job validates that `DB_SNAPSHOT_DATABASE_URL`,
  `DB_SNAPSHOT_S3_URI`, `DB_SNAPSHOT_AWS_ROLE_ARN`, and
  `DB_SNAPSHOT_AWS_REGION` are all set; if any required setting is missing, the
  job fails visibly and prints only the missing setting names (never values).
  `DB_SNAPSHOT_KMS_KEY_ID` remains optional. After validation, the job assumes
  the owner-provided AWS IAM role by GitHub Actions OIDC
  (`aws-actions/configure-aws-credentials`) and fails on any authentication
  error before `pg_dump` or S3 upload runs.

The workflow installs a pinned AWS CLI v2 release from the official AWS Linux
installer, checks its SHA-256 before execution, and adds its isolated binary
directory to `GITHUB_PATH`. PostgreSQL clients still come from apt. Both `aws`
and `pg_dump` versions must print before the backup dry run or live snapshot
executes. Update `AWS_CLI_VERSION` and `AWS_CLI_SHA256` together when
upgrading the installer.

Validate a revised branch without production credentials:

```bash
gh workflow run database-snapshot.yml --repo stranske/Manager-Database \
  --ref <branch> -f dry_run=true
```

Record the resulting Actions run URL in the PR. Its `postgres-snapshot-dry-run`
job (install, version, credential isolation, and dry-run steps) must succeed,
and the live `postgres-snapshot` job must be skipped. Local
`pytest tests/test_db_snapshot_restore.py` checks the workflow contract and
fail-closed validation but does not replace this runner evidence.

## Operator Backup Command

```bash
export DB_SNAPSHOT_DATABASE_URL="postgresql://..."
export DB_SNAPSHOT_S3_URI="s3://manager-db-backups/prod"
export DB_SNAPSHOT_KMS_KEY_ID="alias/manager-db-backups"  # optional

python scripts/db_snapshot_restore.py backup --dry-run
python scripts/db_snapshot_restore.py backup
```

The dry run prints a masked JSON plan and does not call `pg_dump` or `aws`.

## Restore Drill

Restore into a disposable database first. Do not point the restore command at
production until the owner has confirmed the target database may be replaced.

Restore never falls back to `DB_URL`. Set the restore target explicitly (by
default `DB_RESTORE_DATABASE_URL`, or the env name passed to
`--database-url-env`).

```bash
export DB_RESTORE_DATABASE_URL="postgresql://..."

python scripts/db_snapshot_restore.py restore \
  --snapshot-uri "s3://manager-db-backups/prod/manager-database-20260611T051500Z.dump" \
  --dry-run

python scripts/db_snapshot_restore.py restore \
  --snapshot-uri "s3://manager-db-backups/prod/manager-database-20260611T051500Z.dump"
```

The restore command downloads the snapshot and runs
`pg_restore --clean --if-exists --no-owner` against the target database.

### CI restore drill (`tests/test_restore_drill.py`)

Separate from `scripts/verify_schema_idempotence.sh` (schema-only, single empty
database) and from live S3 recovery (owner secrets + OIDC), the restore drill in
`tests/test_restore_drill.py` proves that a seeded disposable Postgres database
round-trips through the production backup/restore tooling:

- Creates **two** disposable databases on the shared `pgvector/pgvector:pg16`
  service used by the `postgres-integration` CI job.
- Seeds linked `managers`, `filings`, and `holdings` rows with a stable fixture
  identity logged in the CI output.
- Runs real `pg_dump` and `scripts/db_snapshot_restore.py` `_run_backup` /
  `_run_restore`, stubbing **only** `aws s3 cp` to a local directory (no live
  S3).
- Restores into the explicitly named **second** database, verifies readback on
  a **fresh** connection (manager/filing/holding join), asserts
  `current_database()` is the target and not the source, and calls
  `/health/detailed` with `DB_URL` pointed at the restored database.
- Drops both databases on success and failure; the job log must show the drill
  executed (not skipped), fixture identity, health result, and teardown.

What this drill **does** prove: custom-format snapshot capture and restore moves
manager data into a distinct empty target database and the API health probe can
reach it.

What it **does not** prove: live encrypted S3 upload/download, terraform
reprovisioning, or production timeline recovery — those remain owner-operated
gates documented under **Live verification still missing** in
`docs/reports/design-doc-behavioral-claims-audit.md`.

Local run (Postgres 16 clients on `PATH`, `MGRDB_PG_TEST_URL` aimed at a
maintenance connection):

```bash
export MGRDB_PG_TEST_URL=postgresql://postgres:postgres@localhost:5432/postgres
pytest -q tests/test_restore_drill.py
```

## Owner Prerequisites And Required Secrets

The snapshot workflow does not provision cloud resources, IAM roles, S3
buckets, or GitHub secrets. Before enabling live scheduled or manual
(`dry_run=false`) backups, the repository owner must configure these
prerequisites in AWS and GitHub repository settings:

| Setting | GitHub location | Required | Purpose |
| --- | --- | --- | --- |
| `DB_SNAPSHOT_DATABASE_URL` | Repository secret | Yes | Source Postgres connection URI for live snapshots. |
| `DB_SNAPSHOT_S3_URI` | Repository secret | Yes | Encrypted S3 destination prefix (for example, `s3://manager-db-backups/prod`). |
| `DB_SNAPSHOT_AWS_ROLE_ARN` | Repository secret | Yes | AWS IAM role ARN assumed by GitHub Actions OIDC (`token.actions.githubusercontent.com`, audience `sts.amazonaws.com`) with `s3:PutObject` on the destination prefix; when `DB_SNAPSHOT_KMS_KEY_ID` is set, also grant `kms:GenerateDataKey` and `kms:Decrypt` (required for SSE-KMS multipart uploads) on the selected KMS key and ensure its key policy permits their use. |
| `DB_SNAPSHOT_AWS_REGION` | Repository secret or repository variable | Yes | AWS region for STS role assumption and the destination bucket (for example, `us-east-1`). |
| `DB_SNAPSHOT_KMS_KEY_ID` | Repository secret | Optional | KMS key ID or alias; when set, uploads use `--sse aws:kms`, otherwise `--sse AES256`. |

If any required setting (`DB_SNAPSHOT_DATABASE_URL`, `DB_SNAPSHOT_S3_URI`,
`DB_SNAPSHOT_AWS_ROLE_ARN`, or `DB_SNAPSHOT_AWS_REGION`) is missing or blank on
a scheduled run or manual live run, `Validate live snapshot configuration`
fails before role assumption or upload and prints only the missing setting
names (never values).

## Upload Verification And Object Readback

**Live upload status: unverified.** Manual dry runs (`dry_run=true`) and
automated tests verify client installation, credential isolation, fail-closed
configuration checks, and OIDC role step wiring, but they do not prove a live
S3 upload. Keep live snapshot upload marked **unverified** until an authorized
nonproduction run executes `database-snapshot.yml` with `dry_run=false` (or on
schedule) against configured secrets and records the S3 object readback below.

After an authorized live run succeeds, verify the uploaded object directly from
S3 using the snapshot URI printed by `scripts/db_snapshot_restore.py backup`
(`s3://<bucket>/<prefix>/manager-database-<YYYYMMDDTHHMMSSZ>.dump`):

```bash
aws s3api head-object \
  --bucket "<bucket>" \
  --key "<prefix>/manager-database-<YYYYMMDDTHHMMSSZ>.dump" \
  --query '{LastModified: LastModified, ContentLength: ContentLength, ServerSideEncryption: ServerSideEncryption, SSEKMSKeyId: SSEKMSKeyId}'
```

Record all four readback fields alongside the workflow run URL before marking
live upload verified:

1. **URI**: Exact `s3://<bucket>/<key>` URI returned by the backup step.
2. **Timestamp**: `LastModified` UTC timestamp matching the backup run window.
3. **Nonzero size**: `ContentLength` strictly greater than `0`.
4. **Encryption mode**: `ServerSideEncryption` equals `AES256` (default) or
   `aws:kms` with the expected `SSEKMSKeyId` when `DB_SNAPSHOT_KMS_KEY_ID` is
   set.

## Recovery Evidence

For each production deployment, keep the latest successful workflow run, its
recorded S3 object readback (URI, timestamp, nonzero size, encryption mode),
and one restore dry-run output in the deployment notes. A quarterly restore
drill should restore the newest snapshot into a disposable database and run the
Postgres schema idempotence verifier plus the `/health/detailed` smoke.
`tests/test_restore_drill.py` automates the disposable-database variant in CI
(stubbed S3 transport only); it is not a substitute for live S3 recovery.
