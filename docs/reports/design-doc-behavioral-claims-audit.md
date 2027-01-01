# Design Doc Behavioral Claims Audit

Issue: #1149

Generated: 2026-06-11

## Summary

This audit enumerates behavioral claims from operator-facing design/spec
documents and checks them against the current implementation and tests.

| Classification | Count |
| --- | ---: |
| implemented-and-verified | 7 |
| unimplemented | 3 |
| contradicted | 1 |

## Audit Commands

```bash
rg -n -i "nightly|hourly|rate.?limit|all endpoint|scheduled|every day|quota|SLA" Manager-Intel-Platform.md docs README_bootstrap.md
rg -n "edgar_deployment|news_deployment|digest_deployment|daily_diff_deployment|evaluation_flow_deployment|rate_limit|api_design_guidelines|nightly" tests etl .github/workflows README_bootstrap.md docs/api_design_guidelines.md docs/api_rate_limiting.md
```

## Findings

| Doc reference | Claim | Classification | Implementation or gap evidence | Linked issue |
| --- | --- | --- | --- | --- |
| `Manager-Intel-Platform.md:7` | Nightly ETL job hits official APIs, downloads new filings, parses metadata, extracts tables, and stores PDF/text. | unimplemented | Original review drift required by #1149: the claim was not implemented when the audit issue was filed. Current branch evidence (`etl/edgar_flow.py` `edgar_deployment`, `README_bootstrap.md`, and `tests/test_edgar_flow.py::test_edgar_deployment_has_daily_schedule`) shows the scheduling portion was subsequently resolved by #1142, but the audit keeps the required drift classification and link. | Resolved by #1142. |
| `Manager-Intel-Platform.md:9` | Low-latency news harvester hits feeds hourly and tags items with manager/topic metadata. | implemented-and-verified | `etl/news_flow.py` defines `news_deployment` named `news-hourly` with cron `0 * * * *`; `adapters/news.py` supports RSS/GDELT fetching and topic tagging; `tests/test_news_flow.py::test_news_deployment_has_hourly_schedule` pins the schedule. | None. |
| `Manager-Intel-Platform.md:98` | EDGAR access should respect fair-use by throttling requests. | implemented-and-verified | `adapters/edgar.py:_request_with_retry` applies an env-configurable steady-state outbound request-rate governor before all EDGAR calls; `tests/test_edgar_integration.py::test_outbound_request_rate_governor` verifies pacing sleep and the disabled interval path. | #1185 |
| `Manager-Intel-Platform.md:110` | Parser breakage is mitigated by nightly parser tests and retained prior HTML snapshots. | implemented-and-verified | `.github/workflows/nightly.yml` runs `pytest -m nightly tests/test_parser_snapshot_regression.py -q`; retained fixtures under `tests/fixtures/filing_snapshots/` cover EDGAR 13F XML (`edgar.parse`) and a redacted Companies House CS01 PDF first page with standard PDF text (`uk.parse`). Native CS01 font encoding, AR01 PDFs, HTML filings, and unsupported adapters (Canada, MAS) lack retained snapshots. | #1151 |
| `Manager-Intel-Platform.md:112` | Accidental database drops are mitigated by automated nightly S3 snapshots and terraform reprovisioning. | unimplemented | Original review drift required by #1149: no backup workflow or restore script existed when the audit issue was filed. **Implemented workflow:** `.github/workflows/database-snapshot.yml` splits credential-free manual dry runs (`postgres-snapshot-dry-run`, `contents: read`) from live scheduled and manual runs (`postgres-snapshot`, `id-token: write`); live runs fail visibly with missing setting names when `DB_SNAPSHOT_DATABASE_URL`, `DB_SNAPSHOT_S3_URI`, `DB_SNAPSHOT_AWS_ROLE_ARN`, or `DB_SNAPSHOT_AWS_REGION` are unset (`DB_SNAPSHOT_KMS_KEY_ID` stays optional), assume the owner-provided AWS role by OIDC before running `pg_dump` plus encrypted S3 upload (`docs/runbooks/database-backup-restore.md`). **Tested restore-plan behavior:** `scripts/db_snapshot_restore.py` builds masked backup/restore command plans; restore requires an explicit target env (no `DB_URL` fallback); `tests/test_db_snapshot_restore.py` verifies dry-run isolation, encrypted snapshot URIs, explicit-restore gating, fail-closed live configuration validation (setting names only), OIDC role assumption wiring, and workflow client-install checks without calling live clients. **Tested CI restore drill:** `tests/test_restore_drill.py` dumps a seeded disposable Postgres database and restores into a second disposable database via real `pg_dump`/`pg_restore` with only `aws s3 cp` stubbed; `postgres-integration` CI runs the drill (not skipped), logs fixture identity, `/health/detailed` database connectivity, and teardown (`docs/runbooks/database-backup-restore.md`). **Live verification still missing:** (1) live S3 restore against a target Postgres database and unverified live S3 snapshot upload (no authorized nonproduction or production run has yet recorded object readback — URI, timestamp, nonzero size, encryption mode — with configured secrets and OIDC role), and (2) terraform reprovisioning of the database stack (no terraform module or restore smoke remains in-repo). | #1150, #2110, #2119 |
| `Manager-Intel-Platform.md:203` | The digest covers the last 24 hours of filings and news. | implemented-and-verified | `etl/digest_flow.py` builds filings, news, and alert digests from a configurable lookback; `README_bootstrap.md` documents `DIGEST_LOOKBACK_HOURS`; `tests/test_digest_flow.py::test_build_digest_collects_recent_filings_news_and_alerts` verifies recent filings, news, and alerts are collected. | None. |
| `README_bootstrap.md:69` | Operators can serve the scheduled EDGAR deployment for the nightly Prefect path. | implemented-and-verified | Compose runs `python -m etl.serve_schedules` in the `etl` image with `PREFECT_API_URL` pointed at the local `prefect` service; default schedules remain `edgar-nightly` (`0 4 * * *`) and `news-hourly` (`0 * * * *`). `tests/test_schedule_serving.py` drives `etl.serve_schedules.main` with an accelerated `news-hourly` interval, records a completed Prefect flow run plus fixture SQLite row within 120s, exercises stop/recovery on the same stack, and starts the built ETL image (default CMD, no bind mount) against an isolated Prefect server to read registered crons from the API. | Resolved by #2114 (was #1142). |
| `README_bootstrap.md:82` | Digest scheduling is controlled by digest environment variables. | implemented-and-verified | `etl/digest_flow.py` reads `DIGEST_LOOKBACK_HOURS`, `DIGEST_DRY_RUN`, `DIGEST_EMAIL_TO`, and `DIGEST_EMAIL_FROM`; `digest_deployment` is `manager-digest-daily` at cron `0 13 * * *`. | None. |
| `README_bootstrap.md:241` | Schema validation runs on schema PRs, pushes to main, nightly schedule, and manual dispatch. | implemented-and-verified | `.github/workflows/schema-idempotence.yml` triggers on `schema.sql`, `scripts/verify_schema_idempotence.sh`, workflow changes, `main`, `schedule`, and `workflow_dispatch`, then runs `bash scripts/verify_schema_idempotence.sh`. | None. |
| `docs/api_design_guidelines.md:11` | Original drift: the guideline claimed all API endpoints were rate limited even though only chat write paths used the limiter. | contradicted | Original review drift required by #1149: `api/chat.py` scoped the limiter to chat write paths while the guideline claimed global API rate limiting. Current branch evidence (`docs/api_rate_limiting.md`, `api/chat.py`, and `tests/test_rate_limit_contract.py`) shows the docs were subsequently aligned by #1145, but the audit keeps the required drift classification and link. | Resolved by #1145. |
| `docs/api_rate_limiting.md:43` | Other API routes are not rate limited unless they explicitly call the chat limiter. | implemented-and-verified | `tests/test_rate_limit_contract.py::test_documented_endpoints_do_not_emit_rate_limit_headers` covers `/chat`, `/managers`, `/api/managers/bulk`, `/api/data`, and health routes as non-429/no rate-limit headers. | Resolved by #1145. |

## Follow-Up Issues Filed

- #1150: Add nightly database snapshot and restore-provisioning contract.
- #1151: Add nightly parser-regression snapshot coverage for filing adapters.

## Notes

The two originally known drift examples from the review packet are classified
as #1149 requires: the EDGAR nightly deployment claim is `unimplemented`, and
the former global rate-limit guideline is `contradicted`. Both rows also record
the current branch evidence showing the per-instance fixes landed in #1142 and
#1145, respectively.
