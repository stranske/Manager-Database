"""Holdings analysis chain for cross-manager and cross-period questions."""

from __future__ import annotations

import json
import time
from datetime import date, datetime
from decimal import Decimal
from typing import Any, cast

from langchain_core.output_parsers import StrOutputParser
from langchain_core.prompts import ChatPromptTemplate
from pydantic import BaseModel, Field, ValidationError

from adapters.base import get_placeholder
from chains.filing_summary import langsmith_tracing_context
from chains.utils import (
    extract_json_text,
    format_delta_summary,
    format_holdings_table,
    rows_to_dicts,
    truncate_context,
)
from etl.point_in_time import holdings_visibility_sql
from llm.cost_tracking import ProviderUsage, ProviderUsageCollector, record_provider_invocation
from scripts.langchain.injection_guard import check_prompt_injection
from tools.langchain_client import ClientInfo
from tools.llm_provider import build_langsmith_metadata

# Models that reject a forced ``tool_choice`` (type ``tool``/``any``) with a 400.
_FORCED_TOOL_REJECTING_PREFIXES = (
    "claude-sonnet-5-5",
    "claude-sonnet-5-6",
    "claude-opus-5-5",
    "claude-fable-5-1",
    "claude-mythos-5-1",
)


def _rejects_forced_tool_use(llm: Any) -> bool:
    """True when structured output would 400 on this model.

    langchain-anthropic's ``with_structured_output`` defaults to ``function_calling``, which
    forces the tool call; the newest Claude models reject that. The ``json_schema`` method is
    not a safe substitute here: the SDK closes every object (``additionalProperties: false``),
    so this schema's untyped ``dict`` fields would come back as ``{}`` and pass validation.
    Skipping the structured chain sends these models straight to the text path, which is the
    same fallback a structured-output failure already takes.
    """
    model = str(getattr(llm, "model", None) or getattr(llm, "model_name", None) or "").lower()
    return model.startswith(_FORCED_TOOL_REJECTING_PREFIXES)


class HoldingsAnalysis(BaseModel):
    """Structured output for holdings analysis."""

    thesis: str = Field(description="Overall investment thesis interpretation")
    top_positions: list[dict] = Field(description="Key positions with context")
    period_changes: list[dict] = Field(description="Notable changes over time")
    cross_manager_overlap: list[dict] | None = Field(
        default=None, description="Other managers holding same securities"
    )
    concentration_metrics: dict = Field(description="HHI, top-10 weight, sector breakdown")


HOLDINGS_ANALYSIS_TEMPLATE = ChatPromptTemplate.from_messages(
    [
        (
            "system",
            """You are a financial analyst assistant. Analyse the holdings data provided
and answer the user's question. Use only the data provided — do not fabricate positions
or values. If the data is insufficient to answer, say so explicitly.
Return JSON matching this schema exactly:
{output_schema}""",
        ),
        (
            "human",
            """{question}

Data context:
{data_context}""",
        ),
    ]
)


class HoldingsAnalysisChain:
    def __init__(self, client_info: ClientInfo, db_conn: Any):
        self.llm: Any = client_info.client
        self.db = db_conn
        self._provider_label = client_info.provider_label
        self._provider = client_info.provider
        self._model = client_info.model
        self.chain = cast(Any, HOLDINGS_ANALYSIS_TEMPLATE) | cast(Any, self.llm) | StrOutputParser()
        self._structured_chain = self._build_structured_chain()

    def _build_structured_chain(self):
        with_structured_output = getattr(self.llm, "with_structured_output", None)
        if not callable(with_structured_output) or _rejects_forced_tool_use(self.llm):
            return None
        try:
            return cast(Any, HOLDINGS_ANALYSIS_TEMPLATE) | cast(
                Any, with_structured_output(HoldingsAnalysis)
            )
        except Exception:
            return None

    @staticmethod
    def _is_missing_table_error(exc: Exception, table_name: str) -> bool:
        message = str(exc).lower()
        return (
            f"no such table: {table_name}" in message
            or (f'relation "{table_name}"' in message and "does not exist" in message)
            or f"undefined table: {table_name}" in message
            or "sqlstate 42p01" in message
        )

    @staticmethod
    def _is_missing_column_error(exc: Exception) -> bool:
        message = str(exc).lower()
        return (
            "no such column:" in message
            or ("column" in message and "does not exist" in message)
            or "undefined column" in message
            or "sqlstate 42703" in message
        )

    @staticmethod
    def _report_date_expr() -> str:
        return "COALESCE(f.period_end, f.filed_date)"

    @staticmethod
    def _json_default(value: Any) -> Any:
        if isinstance(value, (date, datetime)):
            return value.isoformat()
        if isinstance(value, Decimal):
            return float(value)
        return str(value)

    @staticmethod
    def _coerce_dict_list(raw: Any) -> list[dict[str, Any]]:
        if not isinstance(raw, list):
            return []
        return [item for item in raw if isinstance(item, dict)]

    def _execute_fetchall(self, query: str, params: tuple[Any, ...]) -> list[dict[str, Any]]:
        cursor = self.db.cursor()
        cursor.execute(query, params)
        rows = cursor.fetchall()
        return rows_to_dicts(cursor, rows)

    def _rollback_after_recoverable_error(self) -> None:
        # Postgres aborts the current transaction on the first failing statement and
        # refuses further commands until rollback. The context-build queries below
        # tolerate schema mismatches and fall back to alternative shapes, so we must
        # clear the aborted transaction before the next query. SQLite tolerates this
        # but rollback is a safe no-op on SELECT-only chain work.
        rollback = getattr(self.db, "rollback", None)
        if callable(rollback):
            try:
                rollback()
            except Exception:
                pass

    def _build_holdings_query(
        self,
        *,
        manager_ids: list[int] | None,
        cusips: list[str] | None,
        date_range: tuple[date, date] | None,
        as_of: date | datetime | None = None,
        use_filings_join: bool = True,
    ) -> tuple[str, tuple[Any, ...]]:
        placeholder = get_placeholder(self.db)
        clauses: list[str] = []
        params: list[Any] = []
        report_date_expr = self._report_date_expr()

        if manager_ids:
            manager_placeholders = ", ".join([placeholder] * len(manager_ids))
            table_prefix = "f." if use_filings_join else ""
            clauses.append(f"{table_prefix}manager_id IN ({manager_placeholders})")
            params.extend(manager_ids)

        if cusips:
            cusip_placeholders = ", ".join([placeholder] * len(cusips))
            table_prefix = "h." if use_filings_join else ""
            clauses.append(f"{table_prefix}cusip IN ({cusip_placeholders})")
            params.extend(cusips)

        if date_range is not None:
            if use_filings_join:
                clauses.append(f"{report_date_expr} BETWEEN {placeholder} AND {placeholder}")
            else:
                clauses.append(f"report_date BETWEEN {placeholder} AND {placeholder}")
            params.extend([date_range[0], date_range[1]])

        visible, visible_params = holdings_visibility_sql(
            self.db, as_of, "h" if use_filings_join else "holdings"
        )
        if visible != "1=1":
            clauses.append(visible)
            params.extend(visible_params)
        where_sql = " AND ".join(clauses) if clauses else "1=1"
        if use_filings_join:
            query = (
                "SELECT h.*, f.manager_id, f.period_end, f.filed_date, "
                f"{report_date_expr} AS report_date "
                "FROM holdings h "
                "JOIN filings f ON f.filing_id = h.filing_id "
                f"WHERE {where_sql} "
                f"ORDER BY {report_date_expr} DESC, h.value_usd DESC LIMIT 200"
            )
        else:
            query = (
                "SELECT * FROM holdings "
                f"WHERE {where_sql} "
                "ORDER BY report_date DESC, value_usd DESC LIMIT 200"
            )
        return query, tuple(params)

    def _build_holdings_query_without_report_date(
        self,
        *,
        manager_ids: list[int] | None,
        cusips: list[str] | None,
        as_of: date | datetime | None = None,
    ) -> tuple[str, tuple[Any, ...]]:
        placeholder = get_placeholder(self.db)
        clauses: list[str] = []
        params: list[Any] = []

        if manager_ids:
            manager_placeholders = ", ".join([placeholder] * len(manager_ids))
            clauses.append(f"manager_id IN ({manager_placeholders})")
            params.extend(manager_ids)

        if cusips:
            cusip_placeholders = ", ".join([placeholder] * len(cusips))
            clauses.append(f"cusip IN ({cusip_placeholders})")
            params.extend(cusips)

        visible, visible_params = holdings_visibility_sql(self.db, as_of, "holdings")
        if visible != "1=1":
            clauses.append(visible)
            params.extend(visible_params)
        where_sql = " AND ".join(clauses) if clauses else "1=1"
        query = "SELECT * FROM holdings " f"WHERE {where_sql} " "ORDER BY value_usd DESC LIMIT 200"
        return query, tuple(params)

    def _load_holdings_for_context(
        self,
        *,
        manager_ids: list[int] | None,
        cusips: list[str] | None,
        date_range: tuple[date, date] | None,
        as_of: date | datetime | None = None,
    ) -> list[dict[str, Any]]:
        holdings_query, holdings_params = self._build_holdings_query(
            manager_ids=manager_ids, cusips=cusips, date_range=date_range, as_of=as_of
        )
        try:
            return self._execute_fetchall(holdings_query, holdings_params)
        except Exception as exc:
            if not (
                self._is_missing_table_error(exc, "filings") or self._is_missing_column_error(exc)
            ):
                raise
            self._rollback_after_recoverable_error()

        direct_query, direct_params = self._build_holdings_query(
            manager_ids=manager_ids,
            cusips=cusips,
            date_range=date_range,
            as_of=as_of,
            use_filings_join=False,
        )
        try:
            return self._execute_fetchall(direct_query, direct_params)
        except Exception as exc:
            if not self._is_missing_column_error(exc):
                raise
            self._rollback_after_recoverable_error()

        no_date_query, no_date_params = self._build_holdings_query_without_report_date(
            manager_ids=manager_ids,
            cusips=cusips,
            as_of=as_of,
        )
        return self._execute_fetchall(no_date_query, no_date_params)

    def _build_data_context(
        self,
        *,
        manager_ids: list[int] | None = None,
        cusips: list[str] | None = None,
        date_range: tuple[date, date] | None = None,
        as_of: date | datetime | None = None,
    ) -> str:
        """Build prompt context from holdings, diffs, conviction, and overlap tables."""
        holdings = self._load_holdings_for_context(
            manager_ids=manager_ids, cusips=cusips, date_range=date_range, as_of=as_of
        )

        sections: list[str] = ["Holdings:", format_holdings_table(holdings, max_rows=50)]

        if as_of is not None:
            # Derived current-only tables have no knowledge-time contract. Do not
            # leak their later corrections into a historical answer.
            sections.append(f"Knowledge cutoff: {as_of.isoformat()}")
            return "\n".join(sections)

        placeholder = get_placeholder(self.db)
        where_parts: list[str] = []
        where_params: list[Any] = []
        if manager_ids:
            in_sql = ", ".join([placeholder] * len(manager_ids))
            where_parts.append(f"manager_id IN ({in_sql})")
            where_params.extend(manager_ids)
        if date_range is not None:
            where_parts.append(f"report_date BETWEEN {placeholder} AND {placeholder}")
            where_params.extend([date_range[0], date_range[1]])
        where_sql = " AND ".join(where_parts) if where_parts else "1=1"

        diff_attempts: list[tuple[str, tuple[Any, ...]]] = []
        diff_where_parts = list(where_parts)
        diff_where_params = list(where_params)
        if cusips:
            in_sql = ", ".join([placeholder] * len(cusips))
            diff_where_parts.append(f"cusip IN ({in_sql})")
            diff_where_params.extend(cusips)
        diff_where_sql = " AND ".join(diff_where_parts) if diff_where_parts else "1=1"
        diff_attempts.append((diff_where_sql, tuple(diff_where_params)))

        # Some environments expose daily_diffs without a CUSIP column.
        if cusips:
            relaxed_attempt = (where_sql, tuple(where_params))
            if relaxed_attempt not in diff_attempts:
                diff_attempts.append(relaxed_attempt)

        try:
            diffs: list[dict[str, Any]] = []
            for diff_where, diff_params in diff_attempts:
                diff_query = (
                    "SELECT * FROM daily_diffs "
                    f"WHERE {diff_where} "
                    "ORDER BY report_date DESC, value_curr DESC LIMIT 100"
                )
                try:
                    diffs = self._execute_fetchall(diff_query, diff_params)
                    break
                except Exception as exc:
                    if self._is_missing_column_error(exc):
                        self._rollback_after_recoverable_error()
                        continue
                    raise
            sections.extend(["", "Changes:", format_delta_summary(diffs)])
        except Exception:
            self._rollback_after_recoverable_error()
            sections.extend(["", "Changes:", "No prior-period changes available."])

        conviction_where_parts: list[str] = []
        conviction_params: list[Any] = []
        if manager_ids:
            in_sql = ", ".join([placeholder] * len(manager_ids))
            conviction_where_parts.append(f"manager_id IN ({in_sql})")
            conviction_params.extend(manager_ids)
        if date_range is not None:
            conviction_where_parts.append(f"computed_at BETWEEN {placeholder} AND {placeholder}")
            conviction_params.extend([date_range[0], date_range[1]])
        conviction_where_sql = (
            " AND ".join(conviction_where_parts) if conviction_where_parts else "1=1"
        )

        try:
            conviction_query = (
                "SELECT * FROM conviction_scores "
                f"WHERE {conviction_where_sql} "
                "ORDER BY computed_at DESC, conviction_pct DESC LIMIT 50"
            )
            conviction = self._execute_fetchall(conviction_query, tuple(conviction_params))
            if conviction:
                sections.extend(
                    ["", "Conviction Scores:", json.dumps(conviction[:20], default=str)]
                )
        except Exception as exc:
            if not (
                self._is_missing_table_error(exc, "conviction_scores")
                or self._is_missing_column_error(exc)
            ):
                raise
            self._rollback_after_recoverable_error()

        overlap_attempts: list[tuple[str, tuple[Any, ...]]] = []

        overlap_where_parts: list[str] = []
        overlap_params: list[Any] = []
        if manager_ids:
            in_sql = ", ".join([placeholder] * len(manager_ids))
            overlap_where_parts.append(f"manager_id IN ({in_sql})")
            overlap_params.extend(manager_ids)
        if cusips:
            in_sql = ", ".join([placeholder] * len(cusips))
            overlap_where_parts.append(f"cusip IN ({in_sql})")
            overlap_params.extend(cusips)
        if date_range is not None:
            overlap_where_parts.append(f"report_date BETWEEN {placeholder} AND {placeholder}")
            overlap_params.extend([date_range[0], date_range[1]])

        overlap_where = " AND ".join(overlap_where_parts) if overlap_where_parts else "1=1"
        overlap_attempts.append((overlap_where, tuple(overlap_params)))

        # Some environments may expose crowded_trades without manager/date columns.
        if manager_ids or date_range is not None:
            relaxed_where_parts: list[str] = []
            relaxed_params: list[Any] = []
            if cusips:
                in_sql = ", ".join([placeholder] * len(cusips))
                relaxed_where_parts.append(f"cusip IN ({in_sql})")
                relaxed_params.extend(cusips)
            relaxed_where = " AND ".join(relaxed_where_parts) if relaxed_where_parts else "1=1"
            relaxed_attempt = (relaxed_where, tuple(relaxed_params))
            if relaxed_attempt not in overlap_attempts:
                overlap_attempts.append(relaxed_attempt)

        try:
            overlap: list[dict[str, Any]] = []
            for overlap_where, overlap_params_tuple in overlap_attempts:
                overlap_query = (
                    "SELECT * FROM crowded_trades "
                    f"WHERE {overlap_where} "
                    "ORDER BY holder_count DESC, total_value_usd DESC LIMIT 50"
                )
                try:
                    overlap = self._execute_fetchall(overlap_query, overlap_params_tuple)
                    break
                except Exception as exc:
                    if self._is_missing_column_error(exc):
                        self._rollback_after_recoverable_error()
                        continue
                    raise
            if overlap:
                sections.extend(
                    ["", "Cross-Manager Overlap:", json.dumps(overlap[:20], default=str)]
                )
        except Exception:
            self._rollback_after_recoverable_error()

        return truncate_context("\n".join(sections), max_tokens=4000)

    def _guard_input(self, question: str) -> None:
        result = check_prompt_injection(question)
        if result["blocked"]:
            reason = result.get("reason") or "prompt injection detected"
            raise ValueError(f"Prompt injection blocked: {reason}")

    def _guard_filter_inputs(
        self,
        *,
        manager_ids: list[int] | None,
        cusips: list[str] | None,
        date_range: tuple[date, date] | None,
    ) -> None:
        guard_targets: list[Any] = [cusips]
        if manager_ids:
            guard_targets.append(",".join(str(manager_id) for manager_id in manager_ids))
        if date_range is not None:
            guard_targets.append(f"{date_range[0].isoformat()}..{date_range[1].isoformat()}")

        for raw in guard_targets:
            result = check_prompt_injection(raw)
            if result["blocked"]:
                reason = result.get("reason") or "prompt injection detected"
                raise ValueError(f"Prompt injection blocked: {reason}")

    def _guard_prompt_inputs(self, payload: dict[str, Any]) -> None:
        guard_targets = [payload.get("question"), payload.get("data_context")]
        for raw in guard_targets:
            result = check_prompt_injection(raw)
            if result["blocked"]:
                reason = result.get("reason") or "prompt injection detected"
                raise ValueError(f"Prompt injection blocked: {reason}")

    def _analysis_from_decoded(
        self, decoded_payload: dict[str, Any], question: str
    ) -> HoldingsAnalysis:
        thesis = decoded_payload.get("thesis")
        if not isinstance(thesis, str) or not thesis.strip():
            thesis = f"Unable to parse structured response for question: {question}"

        top_positions = self._coerce_dict_list(decoded_payload.get("top_positions"))

        period_changes = self._coerce_dict_list(decoded_payload.get("period_changes"))

        overlap = decoded_payload.get("cross_manager_overlap")
        if overlap is None:
            cross_manager_overlap = None
        elif isinstance(overlap, list):
            cross_manager_overlap = self._coerce_dict_list(overlap)
        else:
            cross_manager_overlap = None

        concentration_metrics = decoded_payload.get("concentration_metrics")
        if not isinstance(concentration_metrics, dict):
            concentration_metrics = {}

        return HoldingsAnalysis(
            thesis=thesis,
            top_positions=top_positions,
            period_changes=period_changes,
            cross_manager_overlap=cross_manager_overlap,
            concentration_metrics=concentration_metrics,
        )

    def _parse_analysis(self, output_text: str, question: str) -> HoldingsAnalysis:
        decoded_payload: dict[str, Any] = {}
        payload = extract_json_text(output_text)
        if payload:
            try:
                return HoldingsAnalysis.model_validate_json(payload)
            except ValidationError:
                try:
                    decoded = json.loads(payload)
                    if isinstance(decoded, dict):
                        decoded_payload = decoded
                except Exception:
                    decoded_payload = {}
            except Exception:
                pass

        return self._analysis_from_decoded(decoded_payload, question)

    def _parse_structured_output(self, raw_output: Any, question: str) -> HoldingsAnalysis | None:
        if isinstance(raw_output, HoldingsAnalysis):
            return raw_output
        if isinstance(raw_output, dict):
            try:
                return HoldingsAnalysis.model_validate(raw_output)
            except ValidationError:
                return self._analysis_from_decoded(raw_output, question)
            except Exception:
                return None
        if isinstance(raw_output, str):
            return self._parse_analysis(raw_output, question)
        return None

    def _invoke_provider(
        self,
        runnable: Any,
        payload: dict[str, Any],
        config: Any,
        *,
        usage_buffer: list[tuple[list[ProviderUsage], int]],
    ) -> Any:
        """Invoke a provider chain and buffer usage for persistence after provider calls complete."""
        collector = ProviderUsageCollector()
        call_config = {**config, "callbacks": [*(config.get("callbacks") or []), collector]}
        started = time.perf_counter()
        completed = False
        try:
            result = runnable.invoke(payload, config=cast(Any, call_config))
            completed = True
            return result
        finally:
            latency_ms = int((time.perf_counter() - started) * 1000)
            usages = collector.usages or ([ProviderUsage()] if completed else [])
            usage_buffer.append((usages, latency_ms))

    def run(
        self,
        question: str,
        *,
        manager_ids: list[int] | None = None,
        cusips: list[str] | None = None,
        date_range: tuple[date, date] | None = None,
        as_of: date | datetime | None = None,
    ) -> HoldingsAnalysis:
        """Answer holdings analysis questions using database-backed context."""
        self._guard_input(question)
        self._guard_filter_inputs(manager_ids=manager_ids, cusips=cusips, date_range=date_range)
        data_context = self._build_data_context(
            manager_ids=manager_ids, cusips=cusips, date_range=date_range, as_of=as_of
        )
        payload = {
            "question": question,
            "data_context": data_context,
            "output_schema": json.dumps(
                HoldingsAnalysis.model_json_schema(), default=self._json_default
            ),
        }
        self._guard_prompt_inputs(payload)

        output_text = ""
        parsed_result: HoldingsAnalysis | None = None
        config: Any = build_langsmith_metadata(operation="holdings-analysis")
        trace_inputs: dict[str, Any] = {"question": question}
        if manager_ids:
            trace_inputs["manager_ids"] = manager_ids
        if cusips:
            trace_inputs["cusips"] = cusips
        if date_range is not None:
            trace_inputs["date_range"] = [date_range[0].isoformat(), date_range[1].isoformat()]

        if as_of is not None:
            trace_inputs["as_of"] = as_of.isoformat()

        usage_buffer: list[tuple[list[ProviderUsage], int]] = []
        try:
            with langsmith_tracing_context(name="holdings-analysis", inputs=trace_inputs):
                if self._structured_chain is not None:
                    try:
                        structured = self._invoke_provider(
                            self._structured_chain, payload, config, usage_buffer=usage_buffer
                        )
                        parsed_result = self._parse_structured_output(structured, question)
                        if parsed_result is not None:
                            output_text = parsed_result.model_dump_json()
                    except Exception:
                        parsed_result = None

                if parsed_result is None:
                    output_text = self._invoke_provider(
                        self.chain, payload, config, usage_buffer=usage_buffer
                    )
                    parsed_result = self._parse_analysis(output_text, question)

            return parsed_result
        finally:
            for usages, latency_ms in usage_buffer:
                for usage in usages:
                    record_provider_invocation(
                        self.db,
                        invocation="analysis",
                        usage=usage,
                        latency_ms=latency_ms,
                        provider=self._provider,
                        model=self._model,
                    )
