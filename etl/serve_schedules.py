"""Serve Prefect deployments for the Compose ETL scheduler."""

from __future__ import annotations

import importlib
import os
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from prefect import serve

from etl.activism_flow import activism_deployment
from etl.conviction_flow import conviction_deployment
from etl.daily_diff_flow import daily_diff_deployment
from etl.data_quality_flow import data_quality_deployment
from etl.digest_flow import digest_deployment
from etl.edgar_flow import edgar_deployment
from etl.evaluation_flow import evaluation_flow_deployment
from etl.news_flow import news_deployment
from etl.uk_flow import uk_flow_deployment

OPT_IN_ENV_VAR = "ETL_OPT_IN_DEPLOYMENTS"

DEFAULT_DEPLOYMENT_NAMES: frozenset[str] = frozenset({"edgar-nightly", "news-hourly"})

DeploymentRecord = tuple[Any, str]

# Every ``*_deployment`` object defined under ``etl/*_flow.py``, keyed by deployment name.
DEPLOYMENT_REGISTRY: Mapping[str, DeploymentRecord] = {
    "activism-ingestion": (
        activism_deployment,
        "Requires Postgres/MinIO connectivity; ingests activism signals from configured sources.",
    ),
    "conviction-nightly": (
        conviction_deployment,
        "Requires filings and holdings in the database; optional conviction tuning env vars.",
    ),
    "daily-diff": (
        daily_diff_deployment,
        "Requires manager and filing data; uses TZ for the morning schedule.",
    ),
    "data-quality": (
        data_quality_deployment,
        "Requires harvest freshness inputs in Postgres; uses TZ for the morning schedule. "
        "Optional DQ_* threshold env vars.",
    ),
    "edgar-nightly": (
        edgar_deployment,
        "Served by default; requires DB_URL, MinIO filing bucket access, and SEC EDGAR reachability.",
    ),
    "manager-digest-daily": (
        digest_deployment,
        "Set DIGEST_EMAIL_TO/DIGEST_EMAIL_FROM (or ALERT_EMAIL_*), SMTP/SendGrid, and "
        "DIGEST_DRY_RUN=false for outbound email.",
    ),
    "news-hourly": (
        news_deployment,
        "Served by default; requires DB_URL and configured NEWS_SOURCES/NEWS_RSS_FEEDS.",
    ),
    "research-assistant-evaluation": (
        evaluation_flow_deployment,
        "Requires evaluation fixtures/data in Postgres and configured LLM credentials for "
        "research-assistant scoring.",
    ),
    "uk-nightly": (
        uk_flow_deployment,
        "Set UK_COMPANY_NUMBERS and COMPANIES_HOUSE_API_KEY for live Companies House ingestion.",
    ),
}


def deployment_names_defined_in_etl() -> set[str]:
    """Collect deployment names exported from ``etl/*_flow.py`` modules."""
    etl_dir = Path(__file__).resolve().parent
    names: set[str] = set()
    for path in sorted(etl_dir.glob("*_flow.py")):
        module = importlib.import_module(f"etl.{path.stem}")
        for attr in dir(module):
            if not attr.endswith("_deployment"):
                continue
            deployment = getattr(module, attr)
            deployment_name = getattr(deployment, "name", None)
            if isinstance(deployment_name, str) and deployment_name:
                names.add(deployment_name)
    return names


def parse_opt_in_deployment_names(raw: str | None) -> set[str]:
    if not raw:
        return set()
    names = {part.strip() for part in raw.split(",") if part.strip()}
    unknown = names.difference(DEPLOYMENT_REGISTRY)
    if unknown:
        joined = ", ".join(sorted(unknown))
        known = ", ".join(sorted(DEPLOYMENT_REGISTRY))
        raise ValueError(
            f"Unknown deployment name(s) in {OPT_IN_ENV_VAR}: {joined}. Known names: {known}"
        )
    return names


def selected_deployment_names(*, enable_all: bool = False) -> set[str]:
    if enable_all:
        return set(DEPLOYMENT_REGISTRY)
    return set(DEFAULT_DEPLOYMENT_NAMES) | parse_opt_in_deployment_names(os.getenv(OPT_IN_ENV_VAR))


def deployments_to_serve(*, enable_all: bool = False) -> list[Any]:
    names = selected_deployment_names(enable_all=enable_all)
    return [DEPLOYMENT_REGISTRY[name][0] for name in sorted(names)]


def validate_deployment_registry_complete(extra_names: Iterable[str] | None = None) -> None:
    """Fail when the registry is missing a deployment defined in ``etl/*_flow.py``."""
    expected = deployment_names_defined_in_etl()
    if extra_names:
        expected |= set(extra_names)
    registered = set(DEPLOYMENT_REGISTRY)
    missing = expected.difference(registered)
    if missing:
        raise AssertionError(f"Missing deployment registration(s): {sorted(missing)}")
    unknown = registered.difference(expected)
    if unknown:
        raise AssertionError(f"Unexpected deployment registration(s): {sorted(unknown)}")


def main() -> None:
    serve(*deployments_to_serve(), pause_on_shutdown=True)


if __name__ == "__main__":
    main()
