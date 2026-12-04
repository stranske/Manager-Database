import asyncio
from pathlib import Path

import httpx
import pytest

from adapters import edgar, uk

SNAPSHOT_DIR = Path(__file__).parent / "fixtures" / "filing_snapshots"


@pytest.fixture(autouse=True)
def deny_network_access(monkeypatch):
    class DenyNetworkAsyncClient:
        def __init__(self, *args, **kwargs):
            raise AssertionError(
                "network access denied in parser snapshot regression tests"
            )

        async def __aenter__(self):
            raise AssertionError(
                "network access denied in parser snapshot regression tests"
            )

        async def __aexit__(self, exc_type, exc, tb):
            return False

    monkeypatch.setattr(httpx, "AsyncClient", DenyNetworkAsyncClient)


@pytest.mark.nightly
def test_edgar_parser_retained_prior_snapshot_fixture():
    raw = (SNAPSHOT_DIR / "edgar_13f_prior_snapshot.xml").read_text()

    rows = asyncio.run(edgar.parse(raw))

    assert rows == [
        {
            "nameOfIssuer": "Example Corp",
            "cusip": "123456789",
            "value": 1000,
            "sshPrnamt": 100,
        },
        {
            "nameOfIssuer": "Sample Holdings Inc",
            "cusip": "987654321",
            "value": 2500,
            "sshPrnamt": 45,
        },
    ]


@pytest.mark.nightly
def test_uk_companies_house_parser_retained_cs01_pdf_snapshot_fixture():
    raw = (SNAPSHOT_DIR / "uk_companies_house_cs01_snapshot.pdf").read_bytes()

    rows = asyncio.run(uk.parse(raw))

    assert rows == [
        {
            "company_name": "Mersey Snapshot Trading Ltd",
            "filing_date": "2024-03-22",
            "filing_type": "confirmation_statement",
            "company_number": "NI654321",
            "errors": [],
            "status": "ok",
        }
    ]