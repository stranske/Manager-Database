"""Natural-language-to-SQL chain for analyst questions."""

from __future__ import annotations

import json
import re
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field
from sqlglot import exp, parse
from sqlglot.errors import OptimizeError, ParseError
from sqlglot.optimizer.scope import Scope, traverse_scope

from adapters.base import is_sqlite
from chains.utils import acquire_connection, guard_context_values
from config import load_runtime_config
from llm.cost_tracking import (
    _ACTIVE_CAPTURE,
    extract_provider_usage,
    record_provider_invocation,
)
from llm.injection import guard_input
from tools.llm_provider import (
    build_langsmith_metadata,
    derive_langsmith_trace_url,
    extract_trace_id,
)

NL_QUERY_SYSTEM_PROMPT = """You are a SQL query generator for a financial manager database.
Given a natural language question, generate a {dialect_name} SELECT query.

IMPORTANT RULES:
1. Generate ONLY SELECT queries — never INSERT, UPDATE, DELETE, DROP, ALTER, or TRUNCATE.
2. Use only tables and columns from the schema below.
3. Always include appropriate WHERE clauses to limit results.
4. Add LIMIT clause (at most 100 rows).
5. Use proper JOIN syntax for related tables.
6. Return the SQL query only, no explanation unless JSON output is explicitly requested.

Database schema:
{schema_ddl}
"""

MAX_RESULT_ROWS = 100
# Application tables that expose a direct ``manager_id`` column for analyst scoping.
_MANAGER_ID_TABLES = frozenset(
    {
        "activism_campaigns",
        "activism_events",
        "activism_filings",
        "contrarian_signals",
        "conviction_scores",
        "daily_diffs",
        "document_managers",
        "documents",
        "filings",
        "manager_attribution",
        "managers",
        "news_items",
    }
)
_MANAGER_SCOPE_UNSUPPORTED_TABLES = frozenset({"manager_similarity"})
_SQLITE_UNSUPPORTED_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"\bilike\b", re.I), "ILIKE is PostgreSQL-only; use LIKE for SQLite"),
    (re.compile(r"\bdate_trunc\s*\(", re.I), "date_trunc() is PostgreSQL-only"),
    (re.compile(r"::\s*[a-zA-Z_][\w]*", re.I), "PostgreSQL cast syntax is not valid SQLite"),
    (
        re.compile(r"\bto_(?:char|date|timestamp)\s*\(", re.I),
        "to_* date functions are PostgreSQL-only",
    ),
)

# SQLGlot uses Func nodes for SQL constructs such as CASE, CAST and EXISTS as well
# as routine calls. Allow the exact node types used for analyst queries. In particular,
# an unknown function or an arbitrary aggregate never inherits approval from Func.
_SUPPORTED_QUERY_FUNCTIONS = frozenset(
    {
        exp.Abs,
        exp.Avg,
        exp.Case,
        exp.Cast,
        exp.Ceil,
        exp.Coalesce,
        exp.Concat,
        exp.Count,
        exp.CurrentDate,
        exp.CurrentTime,
        exp.CurrentTimestamp,
        exp.DenseRank,
        exp.Exists,
        exp.Floor,
        exp.Greatest,
        exp.GroupConcat,
        exp.If,
        exp.Lag,
        exp.Lead,
        exp.Least,
        exp.Length,
        exp.Lower,
        exp.Max,
        exp.Min,
        exp.Nullif,
        exp.Rank,
        exp.Replace,
        exp.Round,
        exp.RowNumber,
        exp.Substring,
        exp.Sum,
        exp.Trim,
        exp.Upper,
    }
)
_DIALECT_QUERY_FUNCTIONS = {
    "sqlite": frozenset({exp.Date, exp.TimeToStr, exp.TsOrDsToTimestamp}),
    "postgres": frozenset(
        {
            exp.Extract,
            exp.StrToDate,
            exp.StrToTime,
            exp.TimestampTrunc,
            exp.TimeToStr,
            exp.UnixToTime,
        }
    ),
}
# These SQLite built-ins can parse as Anonymous, including STRFTIME with modifiers.
_SQLITE_NATIVE_DATE_FUNCTIONS = frozenset(
    {"DATETIME", "JULIANDAY", "STRFTIME", "TIME", "UNIXEPOCH"}
)
_SQLITE_BUILTIN_COLLATIONS = frozenset({"BINARY", "NOCASE", "RTRIM"})
_SUPPORTED_CAST_TYPES = frozenset(
    {
        exp.DataType.Type.BIGINT,
        exp.DataType.Type.BOOLEAN,
        exp.DataType.Type.CHAR,
        exp.DataType.Type.DATE,
        exp.DataType.Type.DATETIME,
        exp.DataType.Type.DECIMAL,
        exp.DataType.Type.DOUBLE,
        exp.DataType.Type.FLOAT,
        exp.DataType.Type.INT,
        exp.DataType.Type.SMALLINT,
        exp.DataType.Type.TEXT,
        exp.DataType.Type.TIME,
        exp.DataType.Type.TIMESTAMP,
        exp.DataType.Type.TIMESTAMPTZ,
        exp.DataType.Type.VARCHAR,
    }
)


def _normalize_manager_ids(raw_manager_ids: Any) -> list[int]:
    if raw_manager_ids is None:
        return []
    values = (
        raw_manager_ids if isinstance(raw_manager_ids, (list, tuple, set)) else [raw_manager_ids]
    )
    normalized: list[int] = []
    for value in values:
        try:
            manager_id = int(value)
        except (TypeError, ValueError):
            continue
        if manager_id not in normalized:
            normalized.append(manager_id)
    return normalized


def _manager_id_in_predicate(table_ref: str, manager_ids: list[int]) -> exp.Expression:
    column = exp.Column(
        this=exp.to_identifier("manager_id"),
        table=exp.to_identifier(table_ref),
    )
    literals = [exp.Literal.number(manager_id) for manager_id in manager_ids]
    if len(literals) == 1:
        return exp.EQ(this=column, expression=literals[0])
    return exp.In(this=column, expressions=literals)


def _and_conjuncts(expression: exp.Expression | None) -> list[exp.Expression]:
    if expression is None:
        return []
    if isinstance(expression, exp.And):
        return _and_conjuncts(expression.this) + _and_conjuncts(expression.expression)
    return [expression]


def _qualified_column(node: exp.Expression) -> tuple[str, str] | None:
    if not isinstance(node, exp.Column):
        return None
    table = node.table
    if isinstance(table, str):
        alias = table
    elif isinstance(table, exp.Identifier):
        alias = table.name
    else:
        return None
    col_name = node.name if isinstance(node.this, exp.Identifier) else None
    if not col_name:
        return None
    return alias.lower(), col_name.lower()


def _filing_id_link_holdings_alias(
    predicate: exp.Expression,
    holdings_aliases: set[str],
    filings_aliases: set[str],
) -> str | None:
    if not isinstance(predicate, exp.EQ):
        return None
    left = _qualified_column(predicate.this)
    right = _qualified_column(predicate.expression)
    if not left or not right:
        return None
    for holdings_ref, filings_ref in ((left, right), (right, left)):
        if (
            holdings_ref[0] in holdings_aliases
            and holdings_ref[1] == "filing_id"
            and filings_ref[0] in filings_aliases
            and filings_ref[1] == "filing_id"
        ):
            return holdings_ref[0]
    return None


def _linked_holdings_aliases(
    query: exp.Select,
    holdings_aliases: set[str],
    filings_aliases: set[str],
) -> set[str]:
    linked: set[str] = set()
    for join in query.args.get("joins") or []:
        for conjunct in _and_conjuncts(join.args.get("on")):
            holdings_alias = _filing_id_link_holdings_alias(
                conjunct, holdings_aliases, filings_aliases
            )
            if holdings_alias is not None:
                linked.add(holdings_alias)
    return linked


def _validate_query_function(node: exp.Func, dialect: str) -> None:
    # Qualified calls can resolve to application routines even with a built-in name.
    if isinstance(node.parent, (exp.Column, exp.Dot)):
        raise ValueError("Qualified SQL functions are not allowed")
    if (
        isinstance(node, exp.Collate)
        and dialect == "sqlite"
        and isinstance(node.expression, (exp.Identifier, exp.Var))
        and node.expression.name.upper() in _SQLITE_BUILTIN_COLLATIONS
    ):
        return
    if type(node) in _SUPPORTED_QUERY_FUNCTIONS or type(node) in _DIALECT_QUERY_FUNCTIONS[dialect]:
        return
    if type(node) is exp.Anonymous:
        if (
            dialect == "sqlite"
            and isinstance(node.this, str)
            and node.name.upper() in _SQLITE_NATIVE_DATE_FUNCTIONS
        ):
            return
        name = node.name
    else:
        name = node.sql_name()
    raise ValueError(f"Unsupported SQL function: {name}")


@contextmanager
def _read_only_query(conn: Any) -> Iterator[None]:
    if is_sqlite(conn):
        was_read_only = conn.execute("PRAGMA query_only").fetchone()[0]
        if not was_read_only:
            conn.execute("PRAGMA query_only = ON")
        try:
            yield
        finally:
            if not was_read_only:
                conn.execute("PRAGMA query_only = OFF")
    else:
        # Psycopg creates a savepoint when the caller already owns a transaction.
        # Rolling back this scope restores both GUCs and preserves earlier writes.
        with conn.transaction(force_rollback=True):
            conn.execute("SET LOCAL transaction_read_only TO on")
            conn.execute("SET LOCAL statement_timeout TO 10000")
            yield


class NLQueryResult(BaseModel):
    """Structured output for the NL query chain."""

    sql: str = Field(description="The generated SELECT SQL query")
    explanation: str = Field(default="", description="Brief explanation of the generated query")
    columns: list[str] = Field(default_factory=list, description="Expected result columns")


class NLQueryChain:
    """Translate a research question into a safe read-only query and answer."""

    def __init__(self, llm: Any | None = None, db_conn: Any | None = None) -> None:
        self.llm = llm
        self.db = db_conn
        self._schema_ddl = self._load_schema_ddl()
        self._known_tables = self._extract_known_tables(self._schema_ddl)

    def _load_schema_ddl(self) -> str:
        """Load public CREATE TABLE statements and omit internal bookkeeping tables."""
        schema_path = Path(__file__).resolve().parents[1] / "schema.sql"
        ddl_chunks: list[str] = []
        active_block: list[str] = []
        skip_block = False
        for raw_line in schema_path.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("--"):
                continue
            upper = line.upper()
            if upper.startswith("CREATE TABLE"):
                skip_block = "API_USAGE" in upper
                active_block = [] if skip_block else [line]
                continue
            if active_block:
                active_block.append(line)
                if line.endswith(");"):
                    ddl_chunks.append("\n".join(active_block))
                    active_block = []
                    skip_block = False
            elif not skip_block and upper.startswith("CREATE INDEX"):
                ddl_chunks.append(line)
        return "\n\n".join(ddl_chunks)

    def _extract_known_tables(self, schema_ddl: str) -> set[str]:
        return {
            match.group(1).lower()
            for match in re.finditer(
                r"CREATE TABLE(?: IF NOT EXISTS)?\s+([a-zA-Z_][\w]*)", schema_ddl, re.I
            )
        }

    def _parse_query(self, sql: str) -> exp.Query:
        """Parse exactly one analyzable, read-only query in the active dialect."""
        dialect = self._connection_dialect()
        try:
            statements = parse(sql, read=dialect)
        except ParseError as exc:
            raise ValueError("SQL could not be structurally analyzed") from exc
        if len(statements) != 1 or not isinstance(statements[0], (exp.Select, exp.SetOperation)):
            raise ValueError("Only one SELECT query is allowed")
        query = statements[0]
        for node in query.walk():
            if isinstance(node, (exp.DML, exp.DDL, exp.Command, exp.Into)):
                raise ValueError("Only read-only SELECT queries are allowed")
            if node.args.get("locks"):
                raise ValueError("Locking SELECT queries are not allowed")
            if isinstance(node, exp.Func) and not isinstance(node, exp.Connector):
                _validate_query_function(node, dialect)
            if isinstance(node, exp.DataType) and node.this not in _SUPPORTED_CAST_TYPES:
                raise ValueError("Unsupported SQL type conversion")
            if isinstance(node, exp.Operator):
                raise ValueError("Explicit SQL operators are not allowed")
        return query

    def _normalize_sql(self, sql: str) -> str:
        compatible, error = self._validate_sql_for_connection(sql, self.db)
        if not compatible:
            raise ValueError(error or "SQL dialect is incompatible with active database")
        query = self._parse_query(sql)
        limit = query.args.get("limit")
        if limit is not None:
            value = limit.expression
            if not isinstance(value, exp.Literal) or value.is_string or not value.this.isdecimal():
                raise ValueError("Unsupported outer LIMIT expression")
            count = min(int(value.this), MAX_RESULT_ROWS)
        else:
            count = MAX_RESULT_ROWS
        offset = query.args.get("offset")
        if offset is not None:
            value = offset.expression
            if not isinstance(value, exp.Literal) or value.is_string or not value.this.isdecimal():
                raise ValueError("Unsupported outer OFFSET expression")
        # Only the root LIMIT is replaced. Subquery limits retain their meaning.
        query.set("limit", exp.Limit(expression=exp.Literal.number(count)))
        return query.sql(dialect=self._connection_dialect())

    def _validate_sql(self, sql: str) -> tuple[bool, str | None]:
        """Check functions throughout the tree and relations in their lexical scopes."""
        try:
            query = self._parse_query(self._normalize_sql(sql))
            table_refs: set[str] = set()
            for scope in traverse_scope(query):
                if not isinstance(scope.expression, (exp.Select, exp.SetOperation)):
                    raise ValueError("Unsupported SQL relation scope")
                for _alias, (_node, source) in scope.selected_sources.items():
                    if isinstance(source, Scope):
                        # CTE/derived queries are checked in their own scopes.
                        continue
                    if not isinstance(source, exp.Table) or not isinstance(
                        source.this, exp.Identifier
                    ):
                        raise ValueError("Unsupported SQL relation")
                    if source.db or source.catalog:
                        raise ValueError("Qualified table names are not allowed")
                    table_refs.add(source.name.lower())
            if not table_refs:
                return False, "SELECT queries must reference at least one known application table"
            unknown_tables = sorted(table_refs - self._known_tables)
            if unknown_tables:
                return False, f"Unknown tables referenced: {', '.join(unknown_tables)}"
        except (ValueError, OptimizeError, ParseError) as exc:
            return False, str(exc)
        return True, None

    def _connection_dialect(self, conn: Any | None = None) -> str:
        active_conn = conn if conn is not None else self.db
        if active_conn is None:
            return "postgres" if load_runtime_config().db_url else "sqlite"
        return "sqlite" if is_sqlite(active_conn) else "postgres"

    def _dialect_prompt_label(self) -> str:
        if self._connection_dialect() == "sqlite":
            return "SQLite-compatible"
        return "PostgreSQL-compatible"

    def _validate_sql_for_connection(self, sql: str, conn: Any) -> tuple[bool, str | None]:
        """Reject dialect-specific SQL before it reaches the active connection."""
        if self._connection_dialect(conn) != "sqlite":
            return True, None
        for pattern, message in _SQLITE_UNSUPPORTED_PATTERNS:
            if pattern.search(sql):
                return False, message
        return True, None

    def _scope_sql_to_managers(self, sql: str, manager_ids: list[int]) -> str:
        """Inject manager_id filters or reject query shapes that cannot be scoped."""
        if not manager_ids:
            return sql
        query = self._parse_query(sql)
        if isinstance(query, exp.SetOperation):
            raise ValueError("Manager scope cannot be applied to UNION queries")
        if not isinstance(query, exp.Select):
            raise ValueError("Manager scope cannot be applied to this query shape")

        scopes = list(traverse_scope(query))
        if len(scopes) != 1 or scopes[0].expression is not query:
            raise ValueError("Manager scope cannot be applied to queries with nested subqueries")
        root_scope = scopes[0]

        predicates: list[exp.Expression] = []
        seen_refs: set[str] = set()
        has_holdings = False
        has_filings = False
        holdings_aliases: set[str] = set()
        filings_aliases: set[str] = set()
        for alias_name, (_node, source) in root_scope.selected_sources.items():
            if isinstance(source, Scope):
                raise ValueError("Manager scope cannot be applied to derived table sources")
            if not isinstance(source, exp.Table) or not isinstance(source.this, exp.Identifier):
                raise ValueError("Manager scope cannot be applied to this query shape")
            table_name = source.name.lower()
            if table_name in _MANAGER_SCOPE_UNSUPPORTED_TABLES:
                raise ValueError(f"Manager scope cannot restrict queries against {table_name}")
            table_ref = alias_name or source.name
            normalized_ref = table_ref.lower()
            if table_name == "holdings":
                has_holdings = True
                holdings_aliases.add(normalized_ref)
                continue
            if table_name == "filings":
                has_filings = True
                filings_aliases.add(normalized_ref)
            if table_name not in _MANAGER_ID_TABLES:
                raise ValueError(f"Manager scope cannot restrict queries against {table_name}")
            if table_ref in seen_refs:
                continue
            seen_refs.add(table_ref)
            predicates.append(_manager_id_in_predicate(table_ref, manager_ids))

        if has_holdings and not has_filings:
            raise ValueError(
                "Manager scope cannot restrict holdings queries without a filings relation"
            )
        if has_holdings:
            linked_holdings = _linked_holdings_aliases(query, holdings_aliases, filings_aliases)
            if linked_holdings != holdings_aliases:
                raise ValueError(
                    "Manager scope cannot restrict holdings queries without a filings "
                    "join on filing_id"
                )
        if not predicates:
            raise ValueError("Manager scope cannot be applied: no manager-scoped tables in query")

        combined = predicates[0]
        for predicate in predicates[1:]:
            combined = exp.And(this=combined, expression=predicate)
        existing_where = query.args.get("where")
        if existing_where is not None:
            combined = exp.And(
                this=exp.Paren(this=existing_where.this),
                expression=combined,
            )
        query.set("where", exp.Where(this=combined))
        return query.sql(dialect=self._connection_dialect())

    def _filter_rows_to_managers(
        self, rows: list[dict[str, Any]], manager_ids: list[int]
    ) -> list[dict[str, Any]]:
        if not manager_ids or not rows:
            return rows
        allowed = set(manager_ids)
        if not any("manager_id" in row for row in rows):
            return rows
        filtered: list[dict[str, Any]] = []
        for row in rows:
            if "manager_id" not in row:
                filtered.append(row)
                continue
            try:
                manager_id = int(row["manager_id"])
            except (TypeError, ValueError):
                continue
            if manager_id in allowed:
                filtered.append(row)
        return filtered

    def _execute_query(
        self, sql: str, context: dict[str, Any] | None = None
    ) -> list[dict[str, Any]]:
        """Execute a validated SQL query and return rows as dictionaries."""
        manager_ids = _normalize_manager_ids(context.get("manager_ids") if context else None)
        if manager_ids:
            sql = self._scope_sql_to_managers(sql, manager_ids)

        conn, should_close = acquire_connection(self.db)
        try:
            is_valid_dialect, dialect_error = self._validate_sql_for_connection(sql, conn)
            if not is_valid_dialect:
                raise ValueError(
                    dialect_error or "SQL dialect is incompatible with active database"
                )
            with _read_only_query(conn):
                cursor = conn.execute(sql)
                description = cursor.description or []
                columns = [column[0] for column in description]
                rows = cursor.fetchall()
                results = [dict(zip(columns, row, strict=False)) for row in rows]
                return self._filter_rows_to_managers(results, manager_ids)
        finally:
            if should_close:
                conn.close()

    def _format_results(self, results: list[dict[str, Any]], question: str) -> str:
        """Summarise result rows in a compact analyst-friendly format."""
        if not results:
            return f"No rows matched the question: {question}"
        if len(results) <= 10:
            columns = list(results[0].keys())
            header = " | ".join(columns)
            divider = " | ".join(["---"] * len(columns))
            body = [" | ".join(str(row.get(column, "")) for column in columns) for row in results]
            return "\n".join([f"Returned {len(results)} row(s).", header, divider, *body])
        sample = results[:3]
        column_summary = ", ".join(results[0].keys())
        return (
            f"Returned {len(results)} rows for '{question}'. "
            f"Columns: {column_summary}. Sample rows: {json.dumps(sample, default=str)}"
        )

    def _context_prompt(self, context: dict[str, Any] | None) -> str:
        if not context:
            return ""
        filters: list[str] = []
        manager_ids = context.get("manager_ids")
        if manager_ids:
            filters.append(f"- Restrict results to manager_ids={manager_ids}")
        manager_name = context.get("manager_name")
        if manager_name:
            filters.append(f"- Restrict results to manager_name={manager_name}")
        filing_id = context.get("filing_id")
        if filing_id:
            filters.append(f"- Restrict results to filing_id={filing_id}")
        date_range = context.get("date_range")
        if date_range:
            filters.append(f"- Restrict results to date_range={date_range}")
        cusips = context.get("cusips")
        if cusips:
            filters.append(f"- Restrict results to cusips={cusips}")
        if not filters:
            return ""
        return "Context filters:\n" + "\n".join(filters) + "\n"

    def _prompt_text(self, question: str, context: dict[str, Any] | None = None) -> str:
        return (
            NL_QUERY_SYSTEM_PROMPT.format(
                dialect_name=self._dialect_prompt_label(),
                schema_ddl=self._schema_ddl,
            )
            + "\n"
            + self._context_prompt(context)
            + f"Question: {question}\n"
        )

    def _provider_model_labels(self, response: Any) -> tuple[str | None, str | None]:
        model: str | None = None
        provider: str | None = None
        metadata = getattr(response, "response_metadata", None)
        if isinstance(metadata, dict):
            raw_model = metadata.get("model_name") or metadata.get("model")
            if isinstance(raw_model, str) and raw_model.strip():
                model = raw_model.strip()
        llm = self.llm
        if llm is not None:
            for attr in ("model_name", "model"):
                raw = getattr(llm, attr, None)
                if isinstance(raw, str) and raw.strip():
                    model = model or raw.strip()
                    break
            for attr in ("_llm_type", "provider"):
                raw = getattr(llm, attr, None)
                if isinstance(raw, str) and raw.strip():
                    provider = raw.strip()
                    break
        return provider, model

    def _invoke_llm(self, prompt: str) -> tuple[str, str | None]:
        if self.llm is None:
            return "SELECT manager_id, name FROM managers ORDER BY name LIMIT 10", None

        config = build_langsmith_metadata(operation="nl-query")
        response = None
        started = time.perf_counter()
        if hasattr(self.llm, "invoke"):
            try:
                response = self.llm.invoke(prompt, config=config)
            except TypeError:
                response = self.llm.invoke(prompt)
        elif callable(self.llm):
            response = self.llm(prompt)
        else:
            raise TypeError("Configured LLM does not support invoke()")

        latency_ms = int((time.perf_counter() - started) * 1000)
        trace_url = derive_langsmith_trace_url(extract_trace_id(response))
        usage_kwargs: dict[str, Any] = {}
        if _ACTIVE_CAPTURE.get() is None:
            provider, model = self._provider_model_labels(response)
            usage_kwargs["provider"] = provider
            usage_kwargs["model"] = model
        # Capture reported usage from the provider response before it is reduced to text.
        record_provider_invocation(
            self.db,
            invocation="chat",
            usage=extract_provider_usage(response),
            latency_ms=latency_ms,
            trace_url=trace_url,
            **usage_kwargs,
        )
        if isinstance(response, str):
            return response, trace_url
        if hasattr(response, "content"):
            return str(response.content), trace_url
        return str(response), trace_url

    def _parse_llm_result(self, raw_response: str) -> NLQueryResult:
        payload = raw_response.strip()
        if payload.startswith("{"):
            try:
                data = json.loads(payload)
                return NLQueryResult(**data)
            except Exception:
                pass
        return NLQueryResult(sql=payload, explanation="", columns=[])

    def run(self, question: str, context: dict[str, Any] | None = None) -> dict[str, Any]:
        """Run the NL-to-SQL pipeline end-to-end."""
        guard_input(question)
        guard_context_values(context)
        prompt = self._prompt_text(question, context)
        raw_response, trace_url = self._invoke_llm(prompt)
        parsed = self._parse_llm_result(raw_response)
        normalized_sql = self._normalize_sql(parsed.sql)
        is_safe, error_message = self._validate_sql(normalized_sql)
        if not is_safe:
            raise ValueError(error_message or "Unsafe SQL rejected")
        results = self._execute_query(normalized_sql, context)
        answer = self._format_results(results, question)
        return {
            "sql": normalized_sql,
            "results": results,
            "answer": answer,
            "trace_url": trace_url,
            "sources": [],
        }
