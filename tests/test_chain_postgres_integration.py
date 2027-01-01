"""Postgres-backed integration tests for chain query paths.

Set ``MGRDB_PG_TEST_URL`` to opt in. The server must have pgvector available, and
the role must be able to create databases and install the schema's extensions.

    MGRDB_PG_TEST_URL=postgresql://postgres:postgres@localhost:5432/postgres \
        pytest tests/test_chain_postgres_integration.py -v
"""

from __future__ import annotations

import json
import os
from collections.abc import Generator
from contextlib import contextmanager
from datetime import date
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from langchain_core.runnables import RunnableLambda

from chains.filing_summary import FilingSummary, FilingSummaryChain
from chains.holdings_analysis import HoldingsAnalysisChain
from chains.nl_query import NLQueryChain
from chains.rag_search import RAGSearchChain
from tools.langchain_client import ClientInfo

ROOT = Path(__file__).resolve().parents[1]
SCHEMA_SQL = ROOT / "schema.sql"

SEEDED_CUSIP = "037833100"
SEEDED_MANAGER_NAME = "Elliott"


class PgFixture:
    def __init__(self, conn: Any, seed: dict[str, int]) -> None:
        self.conn = conn
        self.seed = seed


class FakeResponse:
    def __init__(self, content: str) -> None:
        self.content = content
        self.response_metadata: dict[str, str] = {}


class FakeLLM:
    def __init__(self, response_text: str) -> None:
        self._response_text = response_text
        self.prompts: list[str] = []

    def invoke(self, prompt: str, config: Any = None) -> FakeResponse:
        self.prompts.append(prompt)
        return FakeResponse(self._response_text)


@pytest.fixture(scope="module")
def pg_url() -> str:
    url = os.environ.get("MGRDB_PG_TEST_URL")
    if not url:
        pytest.skip("MGRDB_PG_TEST_URL not set; skipping Postgres chain integration tests")
    return url


@pytest.fixture(scope="module")
def pg_conn(pg_url: str) -> Generator[PgFixture]:
    with _isolated_postgres_conn(pg_url) as conn:
        seed = _seed_chain_fixtures(conn)
        yield PgFixture(conn=conn, seed=seed)


def _split_sql_statements(sql: str) -> list[str]:
    stmts: list[str] = []
    buf: list[str] = []
    in_dollar_quote = False
    dollar_tag = ""
    i = 0
    n = len(sql)

    while i < n:
        ch = sql[i]
        if not in_dollar_quote:
            if ch == "-" and i + 1 < n and sql[i + 1] == "-":
                while i < n and sql[i] != "\n":
                    i += 1
                continue
            if ch == "$":
                j = i + 1
                while j < n and sql[j] != "$":
                    j += 1
                if j < n:
                    tag = sql[i : j + 1]
                    in_dollar_quote = True
                    dollar_tag = tag
                    buf.append(tag)
                    i = j + 1
                    continue
            if ch == ";":
                buf.append(";")
                stmt = "".join(buf).strip()
                if stmt:
                    stmts.append(stmt)
                buf = []
                i += 1
                continue
        else:
            if sql[i : i + len(dollar_tag)] == dollar_tag:
                buf.append(dollar_tag)
                i += len(dollar_tag)
                in_dollar_quote = False
                dollar_tag = ""
                continue

        buf.append(ch)
        i += 1

    remaining = "".join(buf).strip()
    if remaining:
        stmts.append(remaining)
    return stmts


@contextmanager
def _isolated_postgres_conn(pg_url: str) -> Generator[Any]:
    """Create and clean up a test database on the configured server."""
    psycopg = pytest.importorskip("psycopg")
    from psycopg import sql

    database = f"mgrdb_integration_{uuid4().hex}"
    identifier = sql.Identifier(database)
    with psycopg.connect(pg_url, autocommit=True) as maintenance:
        maintenance.execute(sql.SQL("CREATE DATABASE {} TEMPLATE template0").format(identifier))
        try:
            with psycopg.connect(pg_url, dbname=database, autocommit=False) as conn:
                conn.execute("SET search_path TO public")
                _apply_schema_sql(conn)
                yield conn
        finally:
            maintenance.execute(sql.SQL("DROP DATABASE {}").format(identifier))


def _apply_schema_sql(conn: Any) -> None:
    for idx, stmt in enumerate(_split_sql_statements(SCHEMA_SQL.read_text()), 1):
        try:
            with conn.cursor() as cur:
                cur.execute(stmt)
        except Exception as exc:
            conn.rollback()
            preview = stmt if len(stmt) <= 400 else stmt[:400] + "..."
            pytest.fail(
                f"schema.sql failed at statement {idx}: {type(exc).__name__}: {exc}\n{preview}"
            )
    conn.commit()


def _seed_chain_fixtures(conn: Any) -> dict[str, int]:
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO managers(name, cik) VALUES (%s, %s) RETURNING manager_id",
            (SEEDED_MANAGER_NAME, "0001791786"),
        )
        manager_id = int(cur.fetchone()[0])
        cur.execute(
            """
            INSERT INTO filings(manager_id, type, period_end, filed_date, source, url, raw_key)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            RETURNING filing_id
            """,
            (
                manager_id,
                "13F-HR",
                date(2026, 3, 31),
                date(2026, 4, 15),
                "sec",
                "https://example.com/filings/elliott-13f",
                "seed-elliott-2026-q1",
            ),
        )
        filing_id = int(cur.fetchone()[0])
        cur.execute(
            """
            INSERT INTO holdings(filing_id, cusip, name_of_issuer, shares, value_usd)
            VALUES (%s, %s, %s, %s, %s)
            """,
            (filing_id, SEEDED_CUSIP, "Apple Inc.", 1000, 150000.0),
        )
        cur.execute(
            """
            INSERT INTO conviction_scores(
                manager_id,
                filing_id,
                cusip,
                name_of_issuer,
                shares,
                value_usd,
                conviction_pct,
                portfolio_weight,
                computed_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                manager_id,
                filing_id,
                SEEDED_CUSIP,
                "Apple Inc.",
                1000,
                150000.0,
                0.8125,
                1.0,
                "2026-04-16T00:00:00Z",
            ),
        )
        cur.execute(
            """
            INSERT INTO news_items(manager_id, published_at, source, headline, url, body_snippet)
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (
                manager_id,
                "2026-04-16T08:00:00Z",
                "Reuters",
                "Elliott increases Apple stake",
                "https://example.com/news/elliott-apple",
                "Elliott disclosed a larger Apple position.",
            ),
        )
    conn.commit()
    return {"manager_id": manager_id, "filing_id": filing_id}


def test_isolated_postgres_conn_cleans_up_after_failure(pg_url: str) -> None:
    psycopg = pytest.importorskip("psycopg")
    with psycopg.connect(pg_url, autocommit=True) as maintenance:
        with pytest.raises(RuntimeError, match="forced test failure"):
            with _isolated_postgres_conn(pg_url) as conn:
                database = conn.info.dbname
                assert database != maintenance.info.dbname
                assert conn.execute("SELECT count(*) FROM managers").fetchone() == (0,)
                raise RuntimeError("forced test failure")

        assert (
            maintenance.execute(
                "SELECT 1 FROM pg_database WHERE datname = %s", (database,)
            ).fetchone()
            is None
        )


def test_rag_search_postgres(pg_conn: PgFixture) -> None:
    seed = pg_conn.seed
    _assert_to_regclass_reachable(pg_conn.conn)
    chain = RAGSearchChain(db_conn=pg_conn.conn)

    _context, sources = chain._structured_search(
        {
            "manager_ids": [seed["manager_id"]],
            "cusips": [],
            "keywords": [],
            "date_range": {"start": "2026-01-01", "end": "2026-12-31"},
        }
    )

    assert any(source.get("filing_id") == seed["filing_id"] for source in sources)


def test_nl_query_postgres(pg_conn: PgFixture) -> None:
    seed = pg_conn.seed
    llm = FakeLLM(
        '{"sql": "SELECT manager_id, name FROM managers ORDER BY manager_id", '
        '"columns": ["manager_id", "name"]}'
    )
    chain = NLQueryChain(llm=llm, db_conn=pg_conn.conn)

    result = chain.run("List all managers")

    assert result["results"] == [{"manager_id": seed["manager_id"], "name": SEEDED_MANAGER_NAME}]
    assert result["sql"].endswith("LIMIT 100")


def test_holdings_analysis_postgres(pg_conn: PgFixture) -> None:
    seed = pg_conn.seed
    client = ClientInfo(
        client=RunnableLambda(
            lambda _payload: json.dumps(
                {
                    "thesis": "ok",
                    "top_positions": [],
                    "period_changes": [],
                    "cross_manager_overlap": None,
                    "concentration_metrics": {},
                }
            )
        ),
        provider="test-provider",
        model="test-model",
    )
    chain = HoldingsAnalysisChain(client_info=client, db_conn=pg_conn.conn)

    context = chain._build_data_context(
        manager_ids=[seed["manager_id"]],
        date_range=(date(2026, 1, 1), date(2026, 12, 31)),
    )
    assert "Conviction Scores:" in context
    assert "conviction_pct" in context

    result = chain.run(
        "Top positions",
        manager_ids=[seed["manager_id"]],
        date_range=(date(2026, 1, 1), date(2026, 12, 31)),
    )

    assert result.thesis == "ok"


def test_filing_summary_chain_postgres(pg_conn: PgFixture) -> None:
    seed = pg_conn.seed
    llm: RunnableLambda[Any, str] = RunnableLambda(
        lambda _payload: json.dumps(
            {
                "manager_name": SEEDED_MANAGER_NAME,
                "filing_date": "2026-04-15",
                "total_positions": 1,
                "total_aum_estimate": "$150.00K",
                "key_positions": [{"cusip": SEEDED_CUSIP, "value_usd": 150000.0}],
                "notable_changes": ["Seeded Apple holding present."],
                "sector_concentration": [{"sector": "Unknown", "weight": 1.0}],
                "risk_flags": [],
            }
        )
    )
    client_info = ClientInfo(client=llm, provider="test-provider", model="test-model")
    chain = FilingSummaryChain(client_info=client_info, db_conn=pg_conn.conn)

    result = chain.run(seed["filing_id"])

    assert isinstance(result, FilingSummary)
    assert result.manager_name == SEEDED_MANAGER_NAME
    assert result.total_positions >= 1


def _assert_to_regclass_reachable(conn: Any) -> None:
    row = conn.execute("SELECT to_regclass(%s)", ("managers",)).fetchone()
    assert row and row[0] == "managers"


def test_postgres_superseded_correction_visibility(pg_conn):
    from datetime import datetime

    from etl.point_in_time import current_holdings_for_filing

    conn = pg_conn.conn
    # Other chain probes can leave a recoverable transaction error.
    conn.rollback()
    filing_id = pg_conn.seed["filing_id"]
    row = conn.execute(
        "SELECT holding_id, shares, knowledge_time, superseded_at FROM holdings "
        "WHERE filing_id=%s ORDER BY holding_id LIMIT 1",
        (filing_id,),
    ).fetchone()
    assert row is not None
    holding_id, old_shares, old_known, old_superseded = row
    conn.execute(
        "UPDATE holdings SET knowledge_time='2026-04-15T00:00:00Z', "
        "superseded_at='2026-05-01T00:00:00Z' WHERE holding_id=%s",
        (holding_id,),
    )
    inserted = conn.execute(
        "INSERT INTO holdings(filing_id,cusip,name_of_issuer,shares,value_usd,knowledge_time) "
        "SELECT filing_id,cusip,name_of_issuer,2000,value_usd,'2026-05-01T00:00:00Z' "
        "FROM holdings WHERE holding_id=%s RETURNING holding_id",
        (holding_id,),
    ).fetchone()[0]
    conn.commit()
    try:
        current = current_holdings_for_filing(conn, filing_id)
        past = current_holdings_for_filing(
            conn, filing_id, datetime.fromisoformat("2026-04-20T00:00:00+00:00")
        )
        assert any(r["shares"] == 2000 for r in current)
        assert not any(r["shares"] == old_shares for r in current)
        assert any(r["shares"] == old_shares for r in past)
        assert not any(r["shares"] == 2000 for r in past)
        chain = HoldingsAnalysisChain(
            client_info=ClientInfo(
                client=RunnableLambda(lambda _: "{}"), provider="test", model="test"
            ),
            db_conn=conn,
        )
        current_context = chain._build_data_context(manager_ids=[pg_conn.seed["manager_id"]])
        assert "2,000" in current_context
        rag = RAGSearchChain(db_conn=conn)
        rag_context, _ = rag._structured_search({"manager_ids": [pg_conn.seed["manager_id"]]})
        assert "shares=2000" in rag_context
    finally:
        conn.rollback()
        conn.execute("DELETE FROM holdings WHERE holding_id=%s", (inserted,))
        conn.execute(
            "UPDATE holdings SET knowledge_time=%s, superseded_at=%s WHERE holding_id=%s",
            (old_known, old_superseded, holding_id),
        )
        conn.commit()
    assert conn.execute(
        "SELECT shares, knowledge_time, superseded_at FROM holdings WHERE holding_id=%s",
        (holding_id,),
    ).fetchone() == (old_shares, old_known, old_superseded)


def test_campaign_identifier_update_and_rollback_postgres(pg_conn: PgFixture, monkeypatch):
    import etl.activism_campaign_flow as campaign_flow

    conn = pg_conn.conn
    filing_id = conn.execute(
        "INSERT INTO activism_filings(manager_id,filing_type,subject_company,subject_cusip,ownership_pct,filed_date,url) VALUES (%s,'SC 13D','Identity Probe','OLD-PG',5.1,'2024-05-01','https://sec/identity') RETURNING filing_id",
        (pg_conn.seed["manager_id"],),
    ).fetchone()[0]
    campaign_flow.materialize_activism_campaigns(conn)
    original = conn.execute(
        "SELECT campaign_id FROM activism_campaign_timeline WHERE filing_id=%s", (filing_id,)
    ).fetchone()[0]
    conn.execute(
        "UPDATE activism_filings SET subject_cusip='NEW-PG' WHERE filing_id=%s", (filing_id,)
    )
    campaign_flow.materialize_activism_campaigns(conn)
    assert conn.execute(
        "SELECT target_identifier FROM activism_campaigns WHERE campaign_id=%s", (original,)
    ).fetchone() == ("NEW-PG",)
    tables = ["activism_campaigns", "activism_campaign_timeline", "activism_documents"]
    before = {t: conn.execute(f"SELECT * FROM {t} ORDER BY 1").fetchall() for t in tables}
    conn.execute(
        "UPDATE activism_filings SET subject_cusip='FAIL-PG' WHERE filing_id=%s", (filing_id,)
    )
    conn.commit()

    def fail_documents(_row):
        raise RuntimeError("forced mid-update failure")

    monkeypatch.setattr(campaign_flow, "_document_references", fail_documents)
    with pytest.raises(RuntimeError, match="forced mid-update"):
        campaign_flow.materialize_activism_campaigns(conn)
    assert {t: conn.execute(f"SELECT * FROM {t} ORDER BY 1").fetchall() for t in tables} == before


def test_nl_query_postgres_structural_bound_and_permitted_join(pg_conn: PgFixture):
    conn = pg_conn.conn
    try:
        conn.execute(
            "INSERT INTO managers(name,cik) SELECT 'Manager ' || i, 'scope-' || i FROM generate_series(1,250) AS i"
        )
        sql = "SELECT m.manager_id FROM managers m LEFT JOIN filings f ON m.manager_id=f.manager_id WHERE EXISTS (SELECT 1 FROM managers LIMIT 1) LIMIT 250 OFFSET 0"
        result = NLQueryChain(llm=FakeLLM(sql), db_conn=conn).run("List managers")
        assert len(result["results"]) == 100
        with pytest.raises(ValueError, match="Unknown tables"):
            NLQueryChain(llm=FakeLLM("SELECT * FROM managers, api_usage"), db_conn=conn).run(
                "List managers"
            )
    finally:
        conn.rollback()
