from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from types import SimpleNamespace
from typing import Any

from langchain_core.runnables import RunnableLambda

from chains.filing_summary import FilingSummaryChain
from chains.holdings_analysis import HoldingsAnalysisChain
from chains.nl_query import NLQueryChain
from llm.cost_tracking import record_provider_invocation
from tests._pg_fakes import StrictPostgresConn
from tools.langchain_client import ClientInfo


def _client_info() -> ClientInfo:
    llm: Any = RunnableLambda(lambda _payload: "{}")
    return ClientInfo(client=llm, provider="test-provider", model="test-model")


def test_filing_summary_usage_log_uses_postgres_schema_and_placeholders() -> None:
    conn = StrictPostgresConn()
    chain = FilingSummaryChain(client_info=_client_info(), db_conn=conn)

    chain._log_usage(filing_id=123, output_text="{}", latency_ms=7, status=1)

    executed_sql = " ".join(conn.statements)
    assert "BIGSERIAL PRIMARY KEY" in executed_sql
    assert "VALUES (%s, %s, %s, %s, %s, %s)" in executed_sql
    assert conn.params[-1] == ("filing_summary_chain", "filing_id:123", 1, 2, 7, 0.0)
    assert conn.committed is True


def test_filing_summary_usage_log_uses_sqlite_schema_and_placeholders() -> None:
    conn = sqlite3.connect(":memory:")
    chain = FilingSummaryChain(client_info=_client_info(), db_conn=conn)

    chain._log_usage(filing_id=123, output_text="{}", latency_ms=7, status=1)

    table_sql = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='api_usage'"
    ).fetchone()
    assert table_sql is not None
    assert "INTEGER PRIMARY KEY" in table_sql[0]
    assert "BIGSERIAL" not in table_sql[0]
    row = conn.execute(
        "SELECT source, endpoint, status, bytes, latency_ms, cost_usd FROM api_usage"
    ).fetchone()
    assert row == ("filing_summary_chain", "filing_id:123", 1, 2, 7, 0.0)


_PAYLOAD = {"question": "Which managers hold AAPL?", "data_context": "", "output_schema": "{}"}


def _persist_holdings_usage_buffer(chain: HoldingsAnalysisChain, usage_buffer: list) -> None:
    for usages, latency_ms in usage_buffer:
        for usage in usages:
            record_provider_invocation(
                chain.db,
                invocation="analysis",
                usage=usage,
                latency_ms=latency_ms,
                provider=chain._provider,
                model=chain._model,
            )


def test_holdings_analysis_usage_log_uses_postgres_schema_and_placeholders() -> None:
    conn = StrictPostgresConn()
    chain = HoldingsAnalysisChain(client_info=_client_info(), db_conn=conn)

    usage_buffer: list = []
    chain._invoke_provider(chain.chain, _PAYLOAD, {}, usage_buffer=usage_buffer)
    _persist_holdings_usage_buffer(chain, usage_buffer)

    executed_sql = " ".join(conn.statements)
    assert "BIGSERIAL PRIMARY KEY" in executed_sql
    assert "VALUES (%s, %s, %s, %s, %s, %s)" in executed_sql
    source, endpoint, status, usage_bytes, _latency_ms, cost = conn.params[-1]
    assert (source, endpoint, status, usage_bytes, cost) == (
        "langchain",
        "test-provider/test-model",
        200,
        -1,
        None,
    )
    # Borrowed connections stay under the caller's transaction control.
    assert conn.committed is False


def test_holdings_analysis_usage_log_uses_sqlite_schema_and_placeholders() -> None:
    conn = sqlite3.connect(":memory:")
    chain = HoldingsAnalysisChain(client_info=_client_info(), db_conn=conn)

    usage_buffer: list = []
    chain._invoke_provider(chain.chain, _PAYLOAD, {}, usage_buffer=usage_buffer)
    _persist_holdings_usage_buffer(chain, usage_buffer)

    table_sql = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='api_usage'"
    ).fetchone()
    assert table_sql is not None
    assert "INTEGER PRIMARY KEY" in table_sql[0]
    assert "BIGSERIAL" not in table_sql[0]
    rows = conn.execute(
        "SELECT source, endpoint, status, bytes, cost_usd FROM api_usage"
    ).fetchall()
    assert rows == [("langchain", "test-provider/test-model", 200, -1, None)]


def test_nl_query_postgres_scopes_read_only_to_generated_sql() -> None:
    sql = (
        "SELECT DATE_TRUNC('MONTH', filed_date) AS month, COUNT(*) AS filing_count "
        "FROM filings WHERE type ILIKE '13f%' GROUP BY 1"
    )

    class QueryConnection(StrictPostgresConn):
        in_query_scope = False
        query_read_only = False

        @contextmanager
        def transaction(self, *, force_rollback: bool):
            assert force_rollback
            self.in_query_scope = True
            try:
                yield
            finally:
                self.in_query_scope = False
                self.query_read_only = False

        def execute(self, statement: str, params: Any = None) -> Any:
            super().execute(statement, params)
            if statement == "SET LOCAL transaction_read_only TO on":
                assert self.in_query_scope
                self.query_read_only = True
            elif statement.startswith("INSERT INTO api_usage"):
                assert not self.in_query_scope
            elif statement.startswith("SELECT DATE_TRUNC"):
                assert self.query_read_only
                return SimpleNamespace(
                    description=[("month",), ("filing_count",)],
                    fetchall=lambda: [("2026-03-01", 2)],
                )
            return None

    conn = QueryConnection()
    result = NLQueryChain(llm=lambda _prompt: sql, db_conn=conn).run("Count 13F filings by month")

    assert result["results"] == [{"month": "2026-03-01", "filing_count": 2}]
    assert result["sql"].endswith("LIMIT 100")
    assert any(statement.startswith("INSERT INTO api_usage") for statement in conn.statements)
    assert conn.statements[-3:] == [
        "SET LOCAL transaction_read_only TO on",
        "SET LOCAL statement_timeout TO 10000",
        result["sql"],
    ]
    assert not conn.query_read_only
    assert not conn.committed and not conn.closed
