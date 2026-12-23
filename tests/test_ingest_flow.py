import json
import sqlite3
from contextlib import contextmanager

import pytest

import etl.edgar_flow as edgar_flow
import etl.ingest_flow as ingest_flow
import etl.uk_flow as uk_flow


class _USAdapter:
    async def list_new_filings(self, cik, since):
        return [{"accession": "0001-24-000001", "filed": "2024-01-05"}]

    async def download(self, filing):
        return "<xml>payload</xml>"

    async def parse(self, raw):
        return [
            {"nameOfIssuer": "Example Corp", "cusip": "123456789", "value": 1000, "sshPrnamt": 50}
        ]


class _LargeUSAdapter:
    def __init__(self, row_count):
        self.row_count = row_count

    async def list_new_filings(self, _cik, _since):
        return [{"accession": "0001-24-999999", "filed": "2024-01-05"}]

    async def download(self, _filing):
        return "<xml>large</xml>"

    async def parse(self, _raw):
        return [
            {
                "nameOfIssuer": f"Example Corp {index}",
                "cusip": f"12345{index:04d}",
                "value": index,
                "sshPrnamt": index + 1,
            }
            for index in range(self.row_count)
        ]


class _UKAdapter:
    async def list_new_filings(self, company_number, since):
        return [{"transaction_id": "txn-1", "date": "2024-02-03"}]

    async def download(self, filing):
        return b"%PDF-1.4\nfake\n%%EOF"

    async def parse(self, raw):
        return [
            {
                "company_name": "Example Widgets Ltd",
                "company_number": "12345678",
                "filing_date": "2024-02-03",
                "filing_type": "confirmation_statement",
                "errors": [],
                "status": "ok",
            }
        ]


class _UKAdapterWithFormType:
    async def list_new_filings(self, company_number, since):
        return [{"transaction_id": "txn-2", "date": "2024-02-04"}]

    async def download(self, filing):
        return b"%PDF-1.4\nfake\n%%EOF"

    async def parse(self, raw):
        return [
            {
                "company_name": "Alt Type Ltd",
                "company_number": "12345678",
                "filing_date": "2024-02-04",
                "form_type": "CS01",
                "nameOfIssuer": "Not A Real Holding",
                "cusip": "123456789",
                "value": 2000,
                "sshPrnamt": 75,
            }
        ]


class _MetadataOnlyAdapter:
    def __init__(self, *, source, filing_id, date):
        self.source = source
        self.filing_id = filing_id
        self.date = date

    async def list_new_filings(self, identifier, since):
        return [{"id": self.filing_id, "date": self.date}]

    async def download(self, filing):
        return b"metadata"

    async def parse(self, raw):
        return [
            {
                "status": "unsupported",
                "source": self.source,
                "filing_type": f"{self.source}_metadata",
                "errors": [f"{self.source}_documents_not_supported"],
                "raw_bytes": len(raw),
            }
        ]


class _ParseFailureAdapter:
    async def list_new_filings(self, _identifier, _since):
        return [{"accession": "0001-24-000002", "filed": "2024-01-06"}]

    async def download(self, _filing):
        return "<xml>payload</xml>"

    async def parse(self, _raw):
        raise RuntimeError("parse failed")


class _TransactionalConn:
    def __init__(self):
        self.transactions = 0
        self.sql = []

    @contextmanager
    def transaction(self):
        self.transactions += 1
        yield

    def execute(self, sql, params=()):
        self.sql.append((sql, tuple(params)))
        return []


class _MockDbCursor:
    def fetchall(self):
        return []

    def fetchone(self):
        return None


class _PostgresAutocommitConn:
    def __init__(self):
        self.autocommit = True
        self.commits = 0
        self.rollbacks = 0
        self.closed = False
        self.sql = []

    def execute(self, sql, params=()):
        self.sql.append((sql, tuple(params)))
        return _MockDbCursor()

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        self.closed = True


class _TrackingSqliteConn(sqlite3.Connection):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.rollback_called = False
        self.close_called = False

    def rollback(self):
        self.rollback_called = True
        return super().rollback()

    def close(self):
        self.close_called = True
        return super().close()


@pytest.mark.asyncio
async def test_fetch_and_store_us_uses_manager_cik_and_inserts_holdings(tmp_path, monkeypatch):
    db_path = tmp_path / "dev.db"
    conn = sqlite3.connect(db_path)
    conn.execute(
        "CREATE TABLE managers (id INTEGER PRIMARY KEY AUTOINCREMENT, cik TEXT, registry_ids TEXT)"
    )
    conn.execute("INSERT INTO managers(cik, registry_ids) VALUES (?, ?)", ("0000000001", "{}"))
    conn.commit()
    conn.close()

    monkeypatch.setattr(ingest_flow, "get_adapter", lambda _name: _USAdapter())
    put_calls = []
    monkeypatch.setattr(ingest_flow.S3, "put_object", lambda **kwargs: put_calls.append(kwargs))
    monkeypatch.setattr(ingest_flow, "store_document", lambda _raw, **_kwargs: None)

    rows = await ingest_flow.fetch_and_store.fn(
        "0000000001",
        "2024-01-01",
        jurisdiction="us",
        db_path=str(db_path),
    )

    assert rows and rows[0]["cusip"] == "123456789"

    conn = sqlite3.connect(db_path)
    filing = conn.execute(
        "SELECT manager_id, source, external_id, type, storage_key FROM filings"
    ).fetchone()
    holding = conn.execute(
        "SELECT manager_id, cik, accession, cusip, value, sshPrnamt FROM holdings"
    ).fetchone()
    conn.close()

    assert filing == (1, "us", "0001-24-000001", "13F-HR", "raw/us/0001-24-000001.xml")
    assert put_calls[0]["Key"] == "raw/us/0001-24-000001.xml"
    assert holding == (1, "0000000001", "0001-24-000001", "123456789", 1000, 50)


@pytest.mark.asyncio
async def test_fetch_and_store_caps_single_large_filing_return_rows(tmp_path, monkeypatch):
    db_path = tmp_path / "dev.db"
    conn = sqlite3.connect(db_path)
    conn.execute(
        "CREATE TABLE managers (id INTEGER PRIMARY KEY AUTOINCREMENT, cik TEXT, registry_ids TEXT)"
    )
    conn.execute("INSERT INTO managers(cik, registry_ids) VALUES (?, ?)", ("0000000001", "{}"))
    conn.commit()
    conn.close()

    max_results = 3
    monkeypatch.setenv("MAX_RESULTS_IN_MEMORY", str(max_results))
    monkeypatch.setattr(ingest_flow.S3, "put_object", lambda **_kwargs: None)
    monkeypatch.setattr(ingest_flow, "store_document", lambda _raw, **_kwargs: None)

    rows = await ingest_flow.fetch_and_store.fn(
        "0000000001",
        "2024-01-01",
        jurisdiction="us",
        adapter=_LargeUSAdapter(max_results + 1),
        db_path=str(db_path),
    )

    assert len(rows) == max_results

    conn = sqlite3.connect(db_path)
    holdings_count = conn.execute("SELECT COUNT(*) FROM holdings").fetchone()[0]
    conn.close()
    assert holdings_count == max_results + 1


@pytest.mark.asyncio
async def test_fetch_and_store_ignores_invalid_max_results_env(tmp_path, monkeypatch):
    db_path = tmp_path / "dev.db"
    conn = sqlite3.connect(db_path)
    conn.execute(
        "CREATE TABLE managers (id INTEGER PRIMARY KEY AUTOINCREMENT, cik TEXT, registry_ids TEXT)"
    )
    conn.execute("INSERT INTO managers(cik, registry_ids) VALUES (?, ?)", ("0000000001", "{}"))
    conn.commit()
    conn.close()

    monkeypatch.setenv("MAX_RESULTS_IN_MEMORY", "not-an-int")
    monkeypatch.setattr(ingest_flow.S3, "put_object", lambda **_kwargs: None)
    monkeypatch.setattr(ingest_flow, "store_document", lambda _raw, **_kwargs: None)

    rows = await ingest_flow.fetch_and_store.fn(
        "0000000001",
        "2024-01-01",
        jurisdiction="us",
        adapter=_USAdapter(),
        db_path=str(db_path),
    )

    assert rows and rows[0]["cusip"] == "123456789"


@pytest.mark.asyncio
async def test_fetch_and_store_rolls_back_and_closes_when_parse_fails(tmp_path, monkeypatch):
    db_path = tmp_path / "dev.db"
    conn = sqlite3.connect(db_path)
    conn.execute(
        "CREATE TABLE managers (id INTEGER PRIMARY KEY AUTOINCREMENT, cik TEXT, registry_ids TEXT)"
    )
    conn.execute("INSERT INTO managers(cik, registry_ids) VALUES (?, ?)", ("0000000001", "{}"))
    conn.commit()
    conn.close()

    tracked_conn = sqlite3.connect(db_path, factory=_TrackingSqliteConn)
    monkeypatch.setattr(ingest_flow, "connect_db", lambda _db_path: tracked_conn)
    monkeypatch.setattr(ingest_flow.S3, "put_object", lambda **_kwargs: None)

    with pytest.raises(RuntimeError, match="parse failed"):
        await ingest_flow.fetch_and_store.fn(
            "0000000001",
            "2024-01-01",
            jurisdiction="us",
            adapter=_ParseFailureAdapter(),
            db_path=str(db_path),
        )

    assert tracked_conn.rollback_called is True
    assert tracked_conn.close_called is True

    probe = sqlite3.connect(db_path)
    try:
        probe.execute("CREATE TABLE post_failure_probe (id INTEGER PRIMARY KEY)")
        probe.commit()
    finally:
        probe.close()


@pytest.mark.asyncio
async def test_fetch_and_store_disables_postgres_autocommit_for_unit_of_work(monkeypatch):
    conn = _PostgresAutocommitConn()
    states = []

    def record_ensure_tables(db_conn):
        states.append(("ensure", db_conn.autocommit))

    def record_lookup(db_conn, _jurisdiction, _identifier):
        states.append(("lookup", db_conn.autocommit))
        return 1

    def record_document(_raw, **kwargs):
        assert kwargs["connection"] is conn
        assert kwargs["manager_id"] == 1
        states.append(("document", conn.autocommit))

    def record_insert_filing(db_conn, **_kwargs):
        states.append(("filing", db_conn.autocommit))
        return 10

    def record_replace_holdings(db_conn, **_kwargs):
        states.append(("holdings", db_conn.autocommit))
        return 1

    monkeypatch.setattr(ingest_flow, "connect_db", lambda _db_path: conn)
    monkeypatch.setattr(ingest_flow, "_ensure_filing_tables", record_ensure_tables)
    monkeypatch.setattr(ingest_flow, "_lookup_manager_id", record_lookup)
    monkeypatch.setattr(ingest_flow, "acquire_manager_ingestion_lock", lambda _conn, _mid: True)
    monkeypatch.setattr(ingest_flow, "release_manager_ingestion_lock", lambda _conn, _mid: None)
    monkeypatch.setattr(ingest_flow, "_insert_filing", record_insert_filing)
    monkeypatch.setattr(ingest_flow, "store_document", record_document)
    monkeypatch.setattr(ingest_flow, "_replace_holdings_rows", record_replace_holdings)
    monkeypatch.setattr(ingest_flow.S3, "put_object", lambda **_kwargs: None)

    rows = await ingest_flow.fetch_and_store.fn(
        "0000000001",
        "2024-01-01",
        jurisdiction="us",
        adapter=_USAdapter(),
    )

    assert rows and rows[0]["cusip"] == "123456789"
    assert states == [
        ("ensure", False),
        ("lookup", False),
        ("document", False),
        ("filing", False),
        ("holdings", False),
    ]
    assert conn.commits == 2
    assert conn.rollbacks == 0
    assert conn.autocommit is True
    assert conn.closed is True


@pytest.mark.asyncio
async def test_fetch_and_store_rolls_back_and_closes_when_transaction_setup_fails(monkeypatch):
    conn = _PostgresAutocommitConn()

    def fail_transactional_writes(_conn):
        raise RuntimeError("autocommit unavailable")

    monkeypatch.setattr(ingest_flow, "connect_db", lambda _db_path: conn)
    monkeypatch.setattr(ingest_flow, "_enable_transactional_writes", fail_transactional_writes)

    with pytest.raises(RuntimeError, match="autocommit unavailable"):
        await ingest_flow.fetch_and_store.fn(
            "0000000001",
            "2024-01-01",
            jurisdiction="us",
            adapter=_USAdapter(),
        )

    assert conn.rollbacks == 1
    assert conn.closed is True


@pytest.mark.asyncio
async def test_fetch_and_store_us_replaces_existing_holdings_for_same_filing(tmp_path, monkeypatch):
    db_path = tmp_path / "dev.db"
    conn = sqlite3.connect(db_path)
    conn.execute(
        "CREATE TABLE managers (id INTEGER PRIMARY KEY AUTOINCREMENT, cik TEXT, registry_ids TEXT)"
    )
    conn.execute("INSERT INTO managers(cik, registry_ids) VALUES (?, ?)", ("0000000001", "{}"))
    conn.commit()
    conn.close()

    monkeypatch.setattr(ingest_flow, "get_adapter", lambda _name: _USAdapter())
    monkeypatch.setattr(ingest_flow.S3, "put_object", lambda **_kwargs: None)
    monkeypatch.setattr(ingest_flow, "store_document", lambda _raw, **_kwargs: None)

    await ingest_flow.fetch_and_store.fn(
        "0000000001",
        "2024-01-01",
        jurisdiction="us",
        db_path=str(db_path),
    )
    await ingest_flow.fetch_and_store.fn(
        "0000000001",
        "2024-01-01",
        jurisdiction="us",
        db_path=str(db_path),
    )

    conn = sqlite3.connect(db_path)
    holdings_count = conn.execute("SELECT COUNT(*) FROM holdings").fetchone()[0]
    holding = conn.execute("SELECT accession, cusip, value, sshPrnamt FROM holdings").fetchone()
    conn.close()

    assert holdings_count == 1
    assert holding == ("0001-24-000001", "123456789", 1000, 50)


def test_sqlite_filing_upsert_preserves_identity_and_replaces_children(tmp_path):
    db_path = tmp_path / "dev.db"
    conn = sqlite3.connect(db_path)
    ingest_flow._ensure_filing_tables(conn)

    first_id = ingest_flow._insert_filing(
        conn,
        manager_id=1,
        source="us",
        external_id="0001-24-000001",
        filed_date="2024-01-05",
        filing_type="13F-HR",
        parsed_rows=[
            {"nameOfIssuer": "Example Corp", "cusip": "123456789", "value": 1000, "sshPrnamt": 50}
        ],
    )
    conn.execute(
        """
        INSERT INTO holdings(filing_id, manager_id, cik, accession, filed, nameOfIssuer, cusip, value, sshPrnamt)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            first_id,
            1,
            "0000000001",
            "0001-24-000001",
            "2024-01-05",
            "Example Corp",
            "123456789",
            1000,
            50,
        ),
    )
    conn.commit()

    second_id = ingest_flow._insert_filing(
        conn,
        manager_id=1,
        source="us",
        external_id="0001-24-000001",
        filed_date="2024-01-06",
        filing_type="13F-HR/A",
        parsed_rows=[
            {
                "nameOfIssuer": "Replacement Corp",
                "cusip": "987654321",
                "value": 2000,
                "sshPrnamt": 75,
            }
        ],
    )
    replaced = ingest_flow._replace_holdings_rows(
        conn,
        filing_id=second_id,
        manager_id=1,
        identifier="0000000001",
        external_id="0001-24-000001",
        filed_date="2024-01-06",
        parsed_rows=[
            {
                "nameOfIssuer": "Replacement Corp",
                "cusip": "987654321",
                "value": 2000,
                "sshPrnamt": 75,
            }
        ],
        jurisdiction="us",
    )

    filing = conn.execute(
        "SELECT id, source, external_id, filed_date, type FROM filings WHERE source = ? AND external_id = ?",
        ("us", "0001-24-000001"),
    ).fetchone()
    holdings = conn.execute(
        "SELECT filing_id, accession, cusip, value, sshPrnamt FROM holdings"
    ).fetchall()
    conn.close()

    assert first_id == second_id
    assert filing == (first_id, "us", "0001-24-000001", "2024-01-06", "13F-HR/A")
    assert replaced == 1
    assert holdings == [(first_id, "0001-24-000001", "987654321", 2000, 75)]


@pytest.mark.asyncio
async def test_fetch_and_store_uk_uses_registry_id_and_stores_payload(tmp_path, monkeypatch):
    db_path = tmp_path / "dev.db"
    conn = sqlite3.connect(db_path)
    conn.execute(
        "CREATE TABLE managers (id INTEGER PRIMARY KEY AUTOINCREMENT, cik TEXT, registry_ids TEXT)"
    )
    conn.execute(
        "INSERT INTO managers(cik, registry_ids) VALUES (?, ?)",
        ("", json.dumps({"uk_company_number": "12345678"})),
    )
    conn.commit()
    conn.close()

    monkeypatch.setattr(ingest_flow, "get_adapter", lambda _name: _UKAdapter())
    monkeypatch.setattr(ingest_flow.S3, "put_object", lambda **_kwargs: None)
    monkeypatch.setattr(ingest_flow, "store_document", lambda _raw, **_kwargs: None)

    rows = await ingest_flow.fetch_and_store.fn(
        "12345678",
        "2024-01-01",
        jurisdiction="uk",
        db_path=str(db_path),
    )

    assert rows and rows[0]["filing_type"] == "confirmation_statement"

    conn = sqlite3.connect(db_path)
    filing = conn.execute(
        "SELECT manager_id, source, external_id, type, parsed_payload FROM filings"
    ).fetchone()
    holdings_count = conn.execute("SELECT COUNT(*) FROM holdings").fetchone()[0]
    conn.close()

    assert filing[:4] == (1, "uk", "txn-1", "confirmation_statement")
    payload = json.loads(filing[4])
    assert payload[0]["company_number"] == "12345678"
    assert payload[0]["company_name"] == "Example Widgets Ltd"
    assert holdings_count == 0


@pytest.mark.asyncio
async def test_fetch_and_store_uk_uses_form_type_and_never_inserts_holdings(tmp_path, monkeypatch):
    db_path = tmp_path / "dev.db"
    conn = sqlite3.connect(db_path)
    conn.execute(
        "CREATE TABLE managers (id INTEGER PRIMARY KEY AUTOINCREMENT, cik TEXT, registry_ids TEXT)"
    )
    conn.execute(
        "INSERT INTO managers(cik, registry_ids) VALUES (?, ?)",
        ("", json.dumps({"uk_company_number": "12345678"})),
    )
    conn.commit()
    conn.close()

    monkeypatch.setattr(ingest_flow, "get_adapter", lambda _name: _UKAdapterWithFormType())
    monkeypatch.setattr(ingest_flow.S3, "put_object", lambda **_kwargs: None)
    monkeypatch.setattr(ingest_flow, "store_document", lambda _raw, **_kwargs: None)

    rows = await ingest_flow.fetch_and_store.fn(
        "12345678",
        "2024-01-01",
        jurisdiction="uk",
        db_path=str(db_path),
    )

    assert rows and rows[0]["form_type"] == "CS01"

    conn = sqlite3.connect(db_path)
    filing = conn.execute(
        "SELECT manager_id, source, external_id, type, parsed_payload FROM filings"
    ).fetchone()
    holdings_count = conn.execute("SELECT COUNT(*) FROM holdings").fetchone()[0]
    conn.close()

    assert filing[:4] == (1, "uk", "txn-2", "CS01")
    payload = json.loads(filing[4])
    assert payload[0]["company_number"] == "12345678"
    assert payload[0]["form_type"] == "CS01"
    assert holdings_count == 0


def test_adapter_registry_covers_documented_jurisdictions():
    assert ingest_flow._ADAPTER_MAP == {
        "us": "edgar",
        "uk": "uk",
        "ca": "canada",
        "sg": "mas",
        "au": "asic",
    }
    assert set(ingest_flow._IDENTIFIER_ENV) == {"us", "uk", "ca", "sg", "au"}


def test_replace_holdings_rows_uses_postgres_transaction(monkeypatch):
    conn = _TransactionalConn()

    monkeypatch.setattr(ingest_flow, "_table_columns", lambda _conn, _table: {"filing_id"})
    monkeypatch.setattr(
        ingest_flow,
        "_insert_holdings_rows",
        lambda *args, **kwargs: 2,
    )

    inserted = ingest_flow._replace_holdings_rows(
        conn,
        filing_id=42,
        manager_id=7,
        identifier="0000000001",
        external_id="0001-24-000001",
        filed_date="2024-01-05",
        parsed_rows=[{"cusip": "123456789"}],
        jurisdiction="us",
    )

    assert inserted == 2
    assert conn.transactions == 1
    assert conn.sql == [("DELETE FROM holdings WHERE filing_id = %s", (42,))]


@pytest.mark.parametrize(
    ("jurisdiction", "env_key", "default_value"),
    [
        ("us", "CIK_LIST", "0001791786,0001434997"),
        ("uk", "UK_COMPANY_NUMBERS", ""),
        ("ca", "CA_CIK_LIST", ""),
        ("sg", "SG_ENTITY_IDS", ""),
        ("au", "AU_ASIC_IDS", ""),
    ],
)
def test_default_identifiers_uses_jurisdiction_environment_mapping(
    monkeypatch, jurisdiction, env_key, default_value
):
    monkeypatch.delenv(env_key, raising=False)
    assert ingest_flow._default_identifiers(jurisdiction) == (
        default_value.split(",") if default_value else []
    )

    monkeypatch.setenv(env_key, " ID-1 , ID-2 ")
    assert ingest_flow._default_identifiers(jurisdiction) == ["ID-1", "ID-2"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("jurisdiction", "registry_ids", "identifier", "filing_id", "date"),
    [
        ("ca", {}, "0000000002", "sedar-1", None),
        ("sg", {"sg_entity_id": "MAS-123"}, "MAS-123", "mas-1", "2024-03-01"),
        ("au", {"au_asic_id": "ASIC-123"}, "ASIC-123", "asic-1", "2024-04-01"),
    ],
)
async def test_fetch_and_store_metadata_jurisdictions_store_payload_without_holdings(
    tmp_path,
    monkeypatch,
    jurisdiction,
    registry_ids,
    identifier,
    filing_id,
    date,
):
    db_path = tmp_path / "dev.db"
    conn = sqlite3.connect(db_path)
    conn.execute(
        "CREATE TABLE managers (id INTEGER PRIMARY KEY AUTOINCREMENT, cik TEXT, registry_ids TEXT)"
    )
    conn.execute(
        "INSERT INTO managers(cik, registry_ids) VALUES (?, ?)",
        (identifier if jurisdiction == "ca" else "", json.dumps(registry_ids)),
    )
    conn.commit()
    conn.close()

    monkeypatch.setattr(
        ingest_flow,
        "get_adapter",
        lambda adapter_name: _MetadataOnlyAdapter(
            source=jurisdiction,
            filing_id=filing_id,
            date=date,
        ),
    )
    put_calls = []
    monkeypatch.setattr(ingest_flow.S3, "put_object", lambda **kwargs: put_calls.append(kwargs))
    monkeypatch.setattr(ingest_flow, "store_document", lambda _raw, **_kwargs: None)

    rows = await ingest_flow.fetch_and_store.fn(
        identifier,
        "2024-01-01",
        jurisdiction=jurisdiction,
        db_path=str(db_path),
    )

    assert rows == [
        {
            "status": "unsupported",
            "source": jurisdiction,
            "filing_type": f"{jurisdiction}_metadata",
            "errors": [f"{jurisdiction}_documents_not_supported"],
            "raw_bytes": len(b"metadata"),
        }
    ]

    conn = sqlite3.connect(db_path)
    filing = conn.execute(
        "SELECT manager_id, source, external_id, filed_date, type, parsed_payload FROM filings"
    ).fetchone()
    holdings_count = conn.execute("SELECT COUNT(*) FROM holdings").fetchone()[0]
    conn.close()

    assert filing[:5] == (1, jurisdiction, filing_id, date, f"{jurisdiction}_metadata")
    assert json.loads(filing[5])[0]["status"] == "unsupported"
    assert put_calls[0]["Key"] == f"raw/{jurisdiction}/{filing_id}.pdf"
    assert holdings_count == 0


@pytest.mark.asyncio
async def test_fetch_and_store_rejects_blank_external_id_before_upload(tmp_path, monkeypatch):
    db_path = tmp_path / "dev.db"
    conn = sqlite3.connect(db_path)
    conn.execute(
        "CREATE TABLE managers (id INTEGER PRIMARY KEY AUTOINCREMENT, cik TEXT, registry_ids TEXT)"
    )
    conn.execute(
        "INSERT INTO managers(cik, registry_ids) VALUES (?, ?)",
        ("", json.dumps({"sg_entity_id": "MAS-123"})),
    )
    conn.commit()
    conn.close()

    put_calls = []
    monkeypatch.setattr(ingest_flow.S3, "put_object", lambda **kwargs: put_calls.append(kwargs))
    monkeypatch.setattr(ingest_flow, "store_document", lambda _raw, **_kwargs: None)

    with pytest.raises(ValueError, match="external_id is required"):
        await ingest_flow.fetch_and_store.fn(
            "MAS-123",
            "2024-01-01",
            jurisdiction="sg",
            adapter=_MetadataOnlyAdapter(source="sg", filing_id=" ", date="2024-03-01"),
            db_path=str(db_path),
        )

    assert put_calls == []


@pytest.mark.asyncio
async def test_fetch_and_store_preserves_existing_exact_storage_key(tmp_path, monkeypatch):
    db_path = tmp_path / "dev.db"
    conn = sqlite3.connect(db_path)
    conn.execute(
        "CREATE TABLE managers (id INTEGER PRIMARY KEY AUTOINCREMENT, cik TEXT, registry_ids TEXT)"
    )
    conn.execute(
        "INSERT INTO managers(cik, registry_ids) VALUES (?, ?)",
        ("", json.dumps({"sg_entity_id": "MAS-123"})),
    )
    conn.commit()
    conn.close()

    adapter = _MetadataOnlyAdapter(source="sg", filing_id="shared-id", date="2024-03-01")
    put_calls = []
    monkeypatch.setattr(ingest_flow.S3, "put_object", lambda **kwargs: put_calls.append(kwargs))
    monkeypatch.setattr(ingest_flow, "store_document", lambda _raw, **_kwargs: None)

    await ingest_flow.fetch_and_store.fn(
        "MAS-123", "2024-01-01", jurisdiction="sg", adapter=adapter, db_path=str(db_path)
    )
    with sqlite3.connect(db_path) as conn:
        conn.execute("UPDATE filings SET storage_key = ?", ("raw/legacy-shared-id.pdf",))
        conn.commit()
    await ingest_flow.fetch_and_store.fn(
        "MAS-123", "2024-01-01", jurisdiction="sg", adapter=adapter, db_path=str(db_path)
    )

    assert [call["Key"] for call in put_calls] == [
        "raw/sg/shared-id.pdf",
        "raw/legacy-shared-id.pdf",
    ]


@pytest.mark.asyncio
async def test_edgar_flow_is_us_wrapper(monkeypatch):
    captured = {}

    async def fake_ingest_flow(*, jurisdiction, identifiers, since, fetcher):
        captured["jurisdiction"] = jurisdiction
        captured["identifiers"] = identifiers
        captured["since"] = since
        captured["fetcher"] = fetcher
        return []

    monkeypatch.setattr(edgar_flow.ingest_module, "ingest_flow", fake_ingest_flow)

    rows = await edgar_flow.edgar_flow.fn(cik_list=["0001"], since="2024-01-01")

    assert rows == []
    assert captured["jurisdiction"] == "us"
    assert captured["identifiers"] == ["0001"]
    assert captured["since"] == "2024-01-01"
    assert captured["fetcher"] is not edgar_flow.fetch_and_store


@pytest.mark.asyncio
async def test_uk_flow_is_uk_wrapper(monkeypatch):
    captured = {}

    async def fake_ingest_flow(*, jurisdiction, identifiers, since, fetcher=None):
        captured["jurisdiction"] = jurisdiction
        captured["identifiers"] = identifiers
        captured["since"] = since
        captured["fetcher"] = fetcher
        return []

    monkeypatch.setattr(uk_flow, "ingest_flow", fake_ingest_flow)

    rows = await uk_flow.uk_flow.fn(company_numbers=["12345678"], since="2024-01-01")

    assert rows == []
    assert captured["jurisdiction"] == "uk"
    assert captured["identifiers"] == ["12345678"]
    assert captured["since"] == "2024-01-01"
    assert captured["fetcher"] is None


@pytest.fixture
def filing_index_db(tmp_path, monkeypatch):
    monkeypatch.delenv("DB_URL", raising=False)
    monkeypatch.setenv("USE_SIMPLE_EMBED", "1")
    db_path = tmp_path / "filings.db"
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "CREATE TABLE managers (id INTEGER PRIMARY KEY, name TEXT, cik TEXT, registry_ids TEXT)"
        )
        conn.execute("INSERT INTO managers VALUES (7, 'Example Manager', '0000000001', '{}')")
    monkeypatch.setattr(ingest_flow.S3, "put_object", lambda **_kwargs: None)
    return db_path


class _TwoTextFilingsAdapter(_USAdapter):
    async def list_new_filings(self, _cik, _since):
        return [
            {"accession": "0001-24-000001", "filed": "2024-01-05"},
            {"accession": "0001-24-000002", "filed": "2024-01-06"},
        ]

    async def download(self, filing):
        return f"<xml>portfolio {filing['accession']}</xml>"


@pytest.mark.asyncio
@pytest.mark.parametrize("explicit_path", [True, False])
async def test_fetch_and_store_indexes_raw_filing_in_active_db_with_manager_metadata(
    filing_index_db, tmp_path, monkeypatch, explicit_path
):
    from embeddings import search_documents

    default_db = tmp_path / "unused-default.db"
    monkeypatch.setenv("DB_PATH", str(default_db))
    monkeypatch.setattr(
        ingest_flow, "DB_PATH", str(default_db if explicit_path else filing_index_db)
    )
    captured = []
    store = ingest_flow.store_document

    def record_document(raw, **kwargs):
        captured.append((raw, kwargs))
        return store(raw, **kwargs)

    monkeypatch.setattr(ingest_flow, "store_document", record_document)
    # Two filings exercise indexing while the first filing's writes are pending.
    # Re-ingesting also preserves the existing content-hash deduplication contract.
    for _ in range(2):
        rows = await ingest_flow.fetch_and_store.fn(
            "0000000001",
            "2024-01-01",
            jurisdiction="us",
            adapter=_TwoTextFilingsAdapter(),
            db_path=str(filing_index_db) if explicit_path else None,
        )
        assert len(rows) == 2
    assert len(captured) == 4
    assert not default_db.exists()
    with sqlite3.connect(filing_index_db) as conn:
        assert conn.execute("SELECT COUNT(*) FROM documents").fetchone()[0] == 2
        assert conn.execute("SELECT COUNT(*) FROM filings WHERE manager_id=7").fetchone()[0] == 2
        assert conn.execute("SELECT COUNT(*) FROM holdings WHERE manager_id=7").fetchone()[0] == 2
    results = search_documents("portfolio", str(filing_index_db), manager_id=7)
    assert {doc["content"] for doc in results} == {raw for raw, _ in captured}
    assert {doc["filename"] for doc in results} == {
        "0001-24-000001.xml",
        "0001-24-000002.xml",
    }
    assert all(doc["kind"] == "filing_text" for doc in results)
    assert all(doc["manager_name"] == "Example Manager" for doc in results)
    assert search_documents("portfolio", str(filing_index_db), manager_id=8) == []
    for i, (raw, kwargs) in enumerate(captured):
        external_id = f"0001-24-00000{i % 2 + 1}"
        assert raw == f"<xml>portfolio {external_id}</xml>"
        assert kwargs["db_path"] == str(filing_index_db)
        assert kwargs["manager_id"] == 7
        assert kwargs["kind"] == "filing_text"
        assert kwargs["filename"] == f"{external_id}.xml"


@pytest.mark.asyncio
@pytest.mark.parametrize("failure_stage", ["embedding", "filing"])
async def test_fetch_and_store_index_failure_rolls_back_filing_batch(
    filing_index_db, monkeypatch, failure_stage
):
    import embeddings

    if failure_stage == "embedding":
        original_embed = embeddings.embed_text

        def fail_second_embedding(text):
            if "0001-24-000002" in text:
                raise RuntimeError("index unavailable")
            return original_embed(text)

        monkeypatch.setattr(embeddings, "embed_text", fail_second_embedding)
    else:
        original_insert = ingest_flow._insert_filing

        def fail_second_filing(conn, **kwargs):
            if kwargs["external_id"] == "0001-24-000002":
                raise RuntimeError("filing unavailable")
            return original_insert(conn, **kwargs)

        monkeypatch.setattr(ingest_flow, "_insert_filing", fail_second_filing)

    with pytest.raises(RuntimeError, match="unavailable"):
        await ingest_flow.fetch_and_store.fn(
            "0000000001",
            "2024-01-01",
            jurisdiction="us",
            adapter=_TwoTextFilingsAdapter(),
            db_path=str(filing_index_db),
        )
    with sqlite3.connect(filing_index_db) as conn:
        for table in ["documents", "filings", "holdings"]:
            assert conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] == 0
        # A subsequent writer is not left locked out after the failure.
        conn.execute("INSERT INTO managers VALUES (8, 'Next Manager', '0000000002', '{}')")


@pytest.mark.asyncio
@pytest.mark.parametrize("binary", [True, False])
async def test_fetch_and_store_does_not_index_binary_or_unknown_manager(
    filing_index_db, monkeypatch, binary
):
    class Adapter(_USAdapter):
        async def download(self, _filing):
            return b"binary filing" if binary else "text for unknown manager"

    def unexpected_index(*_args, **_kwargs):
        pytest.fail("Binary or unknown-manager filing must not be indexed")

    monkeypatch.setattr(ingest_flow, "store_document", unexpected_index)
    rows = await ingest_flow.fetch_and_store.fn(
        "0000000001" if binary else "unknown",
        "2024-01-01",
        jurisdiction="us",
        adapter=Adapter(),
        db_path=str(filing_index_db),
    )
    assert len(rows) == (1 if binary else 0)


def test_ingest_document_import_failure_is_not_silently_ignored(monkeypatch):
    import sys

    monkeypatch.setitem(sys.modules, "embeddings", None)
    with pytest.raises(ModuleNotFoundError):
        ingest_flow.store_document("raw filing")


def _period_supersession_db() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.executescript("""
        CREATE TABLE filings (
            filing_id INTEGER PRIMARY KEY, manager_id INTEGER, type TEXT,
            period_end TEXT, filed_date TEXT
        );
        CREATE TABLE holdings (
            holding_id INTEGER PRIMARY KEY AUTOINCREMENT, filing_id INTEGER, cusip TEXT,
            knowledge_time TEXT, superseded_at TEXT, version INTEGER
        );
        INSERT INTO filings VALUES
            (1, 7, '13F-HR', NULL, '2024-03-31'),
            (2, 7, '13F-HR', '2024-03-31', '2024-05-15'),
            (3, 7, '13F-HR', NULL, '2024-08-14'),
            (4, 7, '13F-HR/A', NULL, '2024-08-14');
        INSERT INTO holdings(filing_id, cusip, knowledge_time, version) VALUES
            (1, 'LEGACY', '2024-04-01T00:00:00Z', 1),
            (2, 'AAA', '2024-05-16T00:00:00Z', 1),
            (3, 'OLD', '2024-08-15T00:00:00Z', 1),
            (4, 'NEW', '2024-08-16T00:00:00Z', 1);
    """)
    return conn


def _superseded(conn: sqlite3.Connection) -> dict[str, str | None]:
    return dict(conn.execute("SELECT cusip, superseded_at FROM holdings").fetchall())


def test_known_period_does_not_supersede_null_period_row_on_matching_filed_date():
    conn = _period_supersession_db()

    assert ingest_flow._supersede_prior_period_holdings(
        conn, manager_id=7, filing_id=2, knowledge_time="2024-05-16T00:00:00Z"
    )

    assert _superseded(conn)["LEGACY"] is None
    conn.close()


def test_missing_period_falls_back_to_filed_date_among_null_period_rows_only():
    conn = _period_supersession_db()

    assert ingest_flow._supersede_prior_period_holdings(
        conn, manager_id=7, filing_id=4, knowledge_time="2024-08-16T00:00:00Z"
    )

    assert _superseded(conn) == {
        "LEGACY": None,
        "AAA": None,
        "OLD": "2024-08-16T00:00:00Z",
        "NEW": None,
    }
    conn.close()
