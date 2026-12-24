import hashlib
import json
import sqlite3
import sys
from pathlib import Path

import httpx
import pandas as pd
import pytest

sys.path.append(str(Path(__file__).resolve().parents[1]))

import adapters.edgar as edgar
import etl.edgar_flow as flow


def seed_manager(db_path, cik, manager_id=1):
    conn = sqlite3.connect(db_path)
    conn.execute("""CREATE TABLE IF NOT EXISTS managers (
            manager_id INTEGER PRIMARY KEY,
            name TEXT,
            cik TEXT UNIQUE
        )""")
    conn.execute(
        "INSERT INTO managers(manager_id, name, cik) VALUES (?, ?, ?)",
        (manager_id, "Test Manager", cik),
    )
    conn.commit()
    conn.close()


def make_client(responder):
    class DummyClient:
        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def get(self, url, headers=None):
            return responder(url)

    return DummyClient


def sample_filing_payload():
    return {
        "filings": {
            "recent": {
                "form": ["13F-HR"],
                "filingDate": ["2024-05-01"],
                "accessionNumber": ["0000000000-24-000001"],
                "reportDate": ["2023-12-31"],
            }
        }
    }


def sample_xml():
    return (
        "<edgarSubmission>"
        "<infoTable>"
        "<nameOfIssuer>Example Corp</nameOfIssuer>"
        "<cusip>123456789</cusip>"
        "<value>1000</value>"
        "<shrsOrPrnAmt><sshPrnamt>100</sshPrnamt></shrsOrPrnAmt>"
        "</infoTable>"
        "</edgarSubmission>"
    )


def sample_xml_multiple():
    return (
        "<edgarSubmission>"
        "<infoTable>"
        "<nameOfIssuer>Example Corp</nameOfIssuer>"
        "<cusip>123456789</cusip>"
        "<value>1000</value>"
        "<shrsOrPrnAmt><sshPrnamt>100</sshPrnamt></shrsOrPrnAmt>"
        "</infoTable>"
        "<infoTable>"
        "<nameOfIssuer>Missing Fields</nameOfIssuer>"
        "<cusip></cusip>"
        "<value></value>"
        "<shrsOrPrnAmt><sshPrnamt></sshPrnamt></shrsOrPrnAmt>"
        "</infoTable>"
        "</edgarSubmission>"
    )


@pytest.mark.integration
@pytest.mark.asyncio
async def test_edgar_flow_full_cycle(monkeypatch, tmp_path):
    db_path = tmp_path / "dev.db"
    monkeypatch.setenv("DB_PATH", str(db_path))
    monkeypatch.setenv("USE_SIMPLE_EMBED", "1")
    monkeypatch.setattr(flow, "DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "RAW_DIR", tmp_path)
    monkeypatch.setattr(flow, "ADAPTER", edgar)
    monkeypatch.setattr(flow, "fetch_and_store", flow.fetch_and_store.fn)

    put_calls = []

    def put_object(**kwargs):
        put_calls.append(kwargs)

    monkeypatch.setattr(flow.S3, "put_object", put_object)
    seed_manager(db_path, "0000000000", manager_id=10)

    def responder(url):
        if "submissions/CIK" in url:
            return httpx.Response(
                200, request=httpx.Request("GET", url), json=sample_filing_payload()
            )
        if "primary_doc.xml" in url:
            return httpx.Response(200, request=httpx.Request("GET", url), text=sample_xml())
        raise AssertionError(f"Unexpected URL: {url}")

    monkeypatch.setattr(edgar.httpx, "AsyncClient", make_client(responder))

    rows = await flow.edgar_flow.fn(cik_list=["0000000000"], since="2024-01-01")

    assert rows == [
        {
            "nameOfIssuer": "Example Corp",
            "cusip": "123456789",
            "value": 1000,
            "sshPrnamt": 100,
        }
    ]
    expected_prefix = hashlib.sha256(sample_xml().encode("utf-8")).hexdigest()[:16]
    assert put_calls[0]["Key"] == f"raw/edgar/{expected_prefix}_0000000000-24-000001.xml"
    parsed_path = tmp_path / "parsed.json"
    assert json.loads(parsed_path.read_text()) == rows
    conn = sqlite3.connect(db_path)
    row = conn.execute("SELECT cik, accession, cusip, value, sshPrnamt FROM holdings").fetchone()
    assert row == ("0000000000", "0000000000-24-000001", "123456789", 1000, 100)
    filing = conn.execute(
        "SELECT type, period_end, filed_date FROM filings WHERE manager_id = 10"
    ).fetchone()
    conn.close()
    assert filing == ("13F-HR", "2023-12-31", "2024-05-01")


@pytest.mark.integration
@pytest.mark.asyncio
async def test_fetch_step_with_mocked_http(monkeypatch, tmp_path):
    db_path = tmp_path / "dev.db"
    monkeypatch.setenv("DB_PATH", str(db_path))

    def responder(url):
        return httpx.Response(200, request=httpx.Request("GET", url), json=sample_filing_payload())

    monkeypatch.setattr(edgar.httpx, "AsyncClient", make_client(responder))

    filings = await edgar.list_new_filings("0000000000", "2024-01-01")

    assert filings == [
        {
            "accession": "0000000000-24-000001",
            "cik": "0000000000",
            "filed": "2024-05-01",
            "form": "13F-HR",
            "period_end": "2023-12-31",
        }
    ]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_store_step_with_mocked_storage(monkeypatch, tmp_path):
    db_path = tmp_path / "dev.db"
    monkeypatch.setenv("DB_PATH", str(db_path))
    monkeypatch.setenv("USE_SIMPLE_EMBED", "1")
    monkeypatch.setattr(flow, "DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "ADAPTER", edgar)

    stored = []
    connections = []
    real_connect = flow.connect_db

    def connect(db_path):
        conn = real_connect(db_path)
        connections.append(conn)
        return conn

    monkeypatch.setattr(flow, "connect_db", connect)

    def record_document(raw, **kwargs):
        stored.append((raw, kwargs))

    put_calls = []

    def put_object(**kwargs):
        put_calls.append(kwargs)

    # Mock external storage writes to keep the test local.
    def responder(url):
        if "submissions/CIK" in url:
            return httpx.Response(
                200, request=httpx.Request("GET", url), json=sample_filing_payload()
            )
        if "primary_doc.xml" in url:
            return httpx.Response(200, request=httpx.Request("GET", url), text=sample_xml())
        raise AssertionError(f"Unexpected URL: {url}")

    monkeypatch.setattr(edgar.httpx, "AsyncClient", make_client(responder))
    monkeypatch.setattr(flow, "store_document", record_document)
    monkeypatch.setattr(flow.S3, "put_object", put_object)
    seed_manager(db_path, "0000000000")

    rows = await flow.fetch_and_store.fn("0000000000", "2024-01-01")

    assert rows
    assert len(connections) == 1
    assert stored == [
        (
            sample_xml(),
            {
                "db_path": str(db_path),
                "manager_id": 1,
                "kind": "filing_text",
                "filename": "0000000000-24-000001.xml",
                "connection": connections[0],
            },
        )
    ]
    expected_prefix = hashlib.sha256(sample_xml().encode("utf-8")).hexdigest()[:16]
    assert put_calls[0]["Key"] == f"raw/edgar/{expected_prefix}_0000000000-24-000001.xml"
    conn = sqlite3.connect(db_path)
    row = conn.execute("SELECT cik, accession, cusip, value, sshPrnamt FROM holdings").fetchone()
    conn.close()
    assert row == ("0000000000", "0000000000-24-000001", "123456789", 1000, 100)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_parse_step_with_mocked_input():
    rows = await edgar.parse(sample_xml())
    assert rows == [
        {
            "nameOfIssuer": "Example Corp",
            "cusip": "123456789",
            "value": 1000,
            "sshPrnamt": 100,
        }
    ]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_parse_step_prefers_edgartools_rows(monkeypatch):
    parsed_by_edgartools = [
        {
            "nameOfIssuer": "Maintained Parser Corp",
            "cusip": "987654321",
            "value": 2500,
            "sshPrnamt": 75,
        }
    ]

    def fake_edgartools_parser(raw):
        assert raw == sample_xml()
        return parsed_by_edgartools

    monkeypatch.setattr(edgar, "_parse_13f_with_edgartools", fake_edgartools_parser)

    assert await edgar.parse(sample_xml()) == parsed_by_edgartools


def test_edgartools_table_normalization_matches_legacy_contract():
    rows = edgar._normalize_13f_rows_from_table(
        [
            {
                "Issuer": "Example Corp",
                "Cusip": "123456789",
                "Value": "1,000",
                "SharesPrnAmount": "100",
            }
        ]
    )

    assert rows == [
        {
            "nameOfIssuer": "Example Corp",
            "cusip": "123456789",
            "value": 1000,
            "sshPrnamt": 100,
        }
    ]


def test_edgartools_table_normalization_accepts_dataframe_records():
    rows = edgar._normalize_13f_rows_from_table(
        pd.DataFrame(
            [
                {
                    "Issuer": "Example Corp",
                    "Cusip": "123456789",
                    "Value": "1,000",
                    "SharesPrnAmount": "100",
                }
            ]
        )
    )

    assert rows == [
        {
            "nameOfIssuer": "Example Corp",
            "cusip": "123456789",
            "value": 1000,
            "sshPrnamt": 100,
        }
    ]


def test_real_edgartools_parser_reads_committed_fixture():
    pytest.importorskip("edgar.thirteenf")
    sample_path = Path(__file__).parent / "data" / "sample_13f.xml"

    rows = edgar._parse_13f_with_edgartools(sample_path.read_text())

    assert rows == [
        {
            "nameOfIssuer": "Example Corp",
            "cusip": "123456789",
            "value": 1000,
            "sshPrnamt": 100,
        }
    ]


@pytest.mark.asyncio
async def test_parse_warns_when_edgartools_is_unavailable(monkeypatch, caplog):
    def unavailable_parser(raw):
        raise edgar._EdgartoolsSetupError("edgartools is required for primary 13F parsing")

    monkeypatch.setattr(edgar, "_parse_13f_with_edgartools", unavailable_parser)

    rows = await edgar.parse(sample_xml())

    assert rows == [
        {
            "nameOfIssuer": "Example Corp",
            "cusip": "123456789",
            "value": 1000,
            "sshPrnamt": 100,
        }
    ]
    assert "edgartools setup failure" in caplog.text


@pytest.mark.asyncio
async def test_parse_warns_separately_for_edgartools_parser_runtime_error(monkeypatch, caplog):
    def broken_parser(raw):
        raise RuntimeError("parser rejected valid fixture")

    monkeypatch.setattr(edgar, "_parse_13f_with_edgartools", broken_parser)

    rows = await edgar.parse(sample_xml())

    assert rows == [
        {
            "nameOfIssuer": "Example Corp",
            "cusip": "123456789",
            "value": 1000,
            "sshPrnamt": 100,
        }
    ]
    assert "edgartools setup failure" not in caplog.text
    assert "Falling back to legacy 13F XML parser" in caplog.text


@pytest.mark.integration
@pytest.mark.asyncio
async def test_parse_step_with_mocked_input_multiple_rows():
    # Include missing numeric fields to verify parser defaults to zero.
    rows = await edgar.parse(sample_xml_multiple())
    assert rows == [
        {
            "nameOfIssuer": "Example Corp",
            "cusip": "123456789",
            "value": 1000,
            "sshPrnamt": 100,
        },
        {
            "nameOfIssuer": "Missing Fields",
            "cusip": "",
            "value": 0,
            "sshPrnamt": 0,
        },
    ]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_parse_step_with_mocked_input_fixture():
    sample_path = Path(__file__).parent / "data" / "sample_13f.xml"
    rows = await edgar.parse(sample_path.read_text())

    assert rows == [
        {
            "nameOfIssuer": "Example Corp",
            "cusip": "123456789",
            "value": 1000,
            "sshPrnamt": 100,
        }
    ]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_parse_step_with_mocked_input_empty_document():
    rows = await edgar.parse("<edgarSubmission></edgarSubmission>")
    assert rows == []


@pytest.mark.integration
@pytest.mark.asyncio
async def test_rate_limit_handling(monkeypatch, tmp_path):
    attempts = {"count": 0}
    db_path = tmp_path / "dev.db"
    monkeypatch.setenv("DB_PATH", str(db_path))

    async def fast_sleep(_):
        return None

    class DummyClient:
        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def get(self, url, headers=None):
            attempts["count"] += 1
            return httpx.Response(429, request=httpx.Request("GET", url))

    monkeypatch.setattr(edgar.httpx, "AsyncClient", DummyClient)
    monkeypatch.setattr(edgar.asyncio, "sleep", fast_sleep)

    with pytest.raises(httpx.HTTPStatusError):
        await edgar.list_new_filings("0000000000", "2024-01-01")

    assert attempts["count"] == 3


@pytest.mark.integration
@pytest.mark.asyncio
async def test_outbound_request_rate_governor(monkeypatch):
    sleep_calls: list[float] = []

    async def record_sleep(seconds):
        sleep_calls.append(seconds)

    class DummyClient:
        async def get(self, url, headers=None, params=None):
            return httpx.Response(200, request=httpx.Request("GET", url), json={})

    monkeypatch.setattr(edgar, "_last_edgar_request_at", 0.0)
    monkeypatch.setattr(edgar, "EDGAR_MIN_REQUEST_INTERVAL", 0.11)
    monkeypatch.setattr(edgar, "monotonic", lambda: 0.05)
    monkeypatch.setattr(edgar.asyncio, "sleep", record_sleep)

    await edgar._request_with_retry(
        DummyClient(),
        "https://data.sec.gov/submissions/CIK0000000000.json",
        {"User-Agent": "test"},
        source="edgar",
    )

    assert sleep_calls
    assert sleep_calls[0] >= 0.06

    sleep_calls.clear()
    monkeypatch.setattr(edgar, "_last_edgar_request_at", 0.0)
    monkeypatch.setattr(edgar, "EDGAR_MIN_REQUEST_INTERVAL", 0.0)

    await edgar._request_with_retry(
        DummyClient(),
        "https://data.sec.gov/submissions/CIK0000000000.json",
        {"User-Agent": "test"},
        source="edgar",
    )

    assert sleep_calls == []


def test_edgar_min_request_interval_rejects_non_finite_config(caplog):
    caplog.set_level("WARNING")

    assert edgar._parse_edgar_min_request_interval("inf") == 0.11
    assert "Invalid EDGAR_MIN_REQUEST_INTERVAL" in caplog.text


@pytest.mark.integration
@pytest.mark.asyncio
async def test_malformed_data_handling(monkeypatch, tmp_path):
    db_path = tmp_path / "dev.db"
    monkeypatch.setenv("DB_PATH", str(db_path))
    monkeypatch.setenv("USE_SIMPLE_EMBED", "1")
    monkeypatch.setattr(flow, "DB_PATH", str(db_path))
    monkeypatch.setattr(flow, "RAW_DIR", tmp_path)
    monkeypatch.setattr(flow, "ADAPTER", edgar)
    monkeypatch.setattr(flow, "fetch_and_store", flow.fetch_and_store.fn)
    monkeypatch.setattr(flow.S3, "put_object", lambda **kwargs: None)

    def responder(url):
        if "submissions/CIK" in url:
            return httpx.Response(
                200, request=httpx.Request("GET", url), json=sample_filing_payload()
            )
        if "primary_doc.xml" in url:
            return httpx.Response(200, request=httpx.Request("GET", url), text="<xml>")
        raise AssertionError(f"Unexpected URL: {url}")

    monkeypatch.setattr(edgar.httpx, "AsyncClient", make_client(responder))

    rows = await flow.edgar_flow.fn(cik_list=["0000000000"], since="2024-01-01")

    assert rows == []


@pytest.mark.integration
@pytest.mark.asyncio
async def test_network_timeout_handling(monkeypatch, tmp_path):
    attempts = {"count": 0}
    db_path = tmp_path / "dev.db"
    monkeypatch.setenv("DB_PATH", str(db_path))

    async def fast_sleep(_):
        return None

    class DummyClient:
        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def get(self, url, headers=None):
            attempts["count"] += 1
            raise httpx.ConnectTimeout("timeout", request=httpx.Request("GET", url))

    monkeypatch.setattr(edgar.httpx, "AsyncClient", DummyClient)
    monkeypatch.setattr(edgar.asyncio, "sleep", fast_sleep)

    with pytest.raises(httpx.RequestError):
        await edgar.list_new_filings("0000000000", "2024-01-01")

    assert attempts["count"] == 3
