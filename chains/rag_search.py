"""Dual-retrieval RAG chain for research questions."""

from __future__ import annotations

import datetime as dt
import inspect
import re
from collections.abc import Collection
from typing import Any

from pydantic import BaseModel, Field

from adapters.base import (
    get_placeholder,
    get_table_columns,
    is_sqlite,
    resolve_manager_id_column,
    table_exists,
)
from api.activism import query_activism_campaign_timeline, query_activism_campaigns
from chains.evidence import Evidence
from chains.utils import acquire_connection, guard_context_values
from embeddings import search_documents
from etl.point_in_time import holdings_visibility_sql
from llm.injection import guard_input
from tools.llm_provider import (
    build_langsmith_metadata,
    derive_langsmith_trace_url,
    extract_trace_id,
)

RAG_SYSTEM_PROMPT = """You are a research assistant for an investment manager monitoring platform.
Answer the user's question using ONLY the provided context.

Context includes:
- Document excerpts (from uploaded research notes, memos, PDFs)
- Structured data (from the manager database: holdings, filings, news)

IMPORTANT:
- Cite your sources: reference document IDs, the source IDs shown for holdings, filing dates, or news headlines.
- If the context does not contain enough information, say so explicitly.
- Do not fabricate data or speculate beyond what is provided.
- Be concise but thorough.
"""

_CUSIP_RE = re.compile(r"\b[0-9A-Z]{8,9}\b")
_DATE_RE = re.compile(r"\b(20\d{2}-\d{2}-\d{2})\b")


def _normalize_manager_ids(raw_manager_ids: Any) -> list[int]:
    """Normalize manager ID input into a deduplicated ordered list of ints."""
    if raw_manager_ids is None:
        return []
    raw_values = (
        raw_manager_ids if isinstance(raw_manager_ids, (list, tuple, set)) else [raw_manager_ids]
    )
    normalized: list[int] = []
    for raw_id in raw_values:
        if isinstance(raw_id, bool):
            continue
        try:
            manager_id = int(raw_id)
        except (TypeError, ValueError):
            continue
        if manager_id not in normalized:
            normalized.append(manager_id)
    return normalized


def _supports_keyword(func: Any, name: str) -> bool:
    """Return True if ``func`` accepts ``name`` as a keyword argument."""
    try:
        parameters = inspect.signature(func).parameters.values()
    except (TypeError, ValueError):
        return False
    return any(
        param.kind == inspect.Parameter.VAR_KEYWORD
        or (param.name == name and param.kind != inspect.Parameter.POSITIONAL_ONLY)
        for param in parameters
    )


class RAGSearchResult(BaseModel):
    """Structured output for the RAG search chain."""

    answer: str
    sources: list[Evidence] = Field(default_factory=list)
    confidence: str = Field(default="low")
    trace_url: str | None = None
    campaign_snapshot_status: str | None = None


class RAGSearchChain:
    """Combine vector search with structured database lookups for research answers."""

    def __init__(self, llm: Any | None = None, db_conn: Any | None = None) -> None:
        self.llm = llm
        self.db = db_conn

    def _table_exists(self, conn: Any, table_name: str) -> bool:
        return table_exists(conn, table_name)

    def _match_manager_ids(self, manager_name: str) -> list[int]:
        normalized_name = manager_name.strip().lower()
        if not normalized_name:
            return []
        manager_ids: list[int] = []
        for manager in self._manager_catalog():
            name = str(manager.get("name") or "").strip().lower()
            if name == normalized_name:
                manager_ids.append(int(manager["manager_id"]))
        return manager_ids

    @staticmethod
    def _parse_date_range(value: Any) -> tuple[str, str] | None:
        if isinstance(value, dict):
            start = str(value.get("start") or "").strip()
            end = str(value.get("end") or "").strip()
        elif isinstance(value, (list, tuple)) and len(value) == 2:
            start = str(value[0]).strip()
            end = str(value[1]).strip()
        else:
            return None
        if not start or not end:
            return None
        return (start, end)

    def _manager_catalog(self) -> list[dict[str, Any]]:
        conn, should_close = acquire_connection(self.db)
        try:
            id_column = resolve_manager_id_column(conn)
            cursor = conn.execute(f"SELECT {id_column}, name, cik FROM managers")
            rows = cursor.fetchall()
            return [
                {
                    "manager_id": int(row[0]),
                    "name": str(row[1]),
                    "cik": str(row[2]) if row[2] is not None else None,
                }
                for row in rows
            ]
        except Exception:
            return []
        finally:
            if should_close:
                conn.close()

    def _vector_search(
        self,
        query: str,
        k: int = 5,
        manager_id: int | None = None,
        manager_ids: Collection[int] | None = None,
    ) -> list[dict[str, Any]]:
        """Fetch the most relevant indexed documents for the question."""
        selected_manager_ids = _normalize_manager_ids(manager_ids)
        if manager_id is not None and not isinstance(manager_id, bool):
            single_id = int(manager_id)
            if single_id not in selected_manager_ids:
                selected_manager_ids.insert(0, single_id)

        kwargs: dict[str, Any] = {"k": k}
        if len(selected_manager_ids) > 1:
            kwargs["manager_ids"] = selected_manager_ids
        else:
            kwargs["manager_id"] = selected_manager_ids[0] if selected_manager_ids else None

        if self.db is not None and _supports_keyword(search_documents, "connection"):
            kwargs["connection"] = self.db
        return search_documents(query, **kwargs)

    def _entity_extraction(self, query: str) -> dict[str, Any]:
        """Extract manager, CUSIP, date, and keyword hints without another LLM call."""
        lowered = query.lower()
        manager_ids: list[int] = []
        manager_names: list[str] = []
        for manager in self._manager_catalog():
            name = manager["name"]
            cik = manager.get("cik")
            if name.lower() in lowered or (cik and cik in query):
                manager_ids.append(int(manager["manager_id"]))
                manager_names.append(name)

        dates = _DATE_RE.findall(query)
        date_range: tuple[str, str] | None = None
        if dates:
            date_range = (dates[0], dates[-1])
        elif "yesterday" in lowered:
            yesterday = dt.date.today() - dt.timedelta(days=1)
            date_range = (yesterday.isoformat(), yesterday.isoformat())

        keywords = [
            token for token in re.findall(r"[A-Za-z][A-Za-z0-9_-]+", query) if len(token) >= 4
        ]
        return {
            "manager_ids": manager_ids,
            "manager_names": manager_names,
            "cusips": sorted({match.upper() for match in _CUSIP_RE.findall(query)}),
            "date_range": date_range,
            "keywords": keywords,
        }

    def _merge_context(
        self, entities: dict[str, Any], context: dict[str, Any] | None
    ) -> dict[str, Any]:
        merged = {
            "manager_ids": _normalize_manager_ids(entities.get("manager_ids", [])),
            "manager_names": list(entities.get("manager_names", [])),
            "cusips": list(entities.get("cusips", [])),
            "date_range": entities.get("date_range"),
            "keywords": list(entities.get("keywords", [])),
        }
        if not context:
            return merged

        explicit_manager_ids = _normalize_manager_ids(context.get("manager_ids"))
        if not explicit_manager_ids:
            explicit_manager_ids = _normalize_manager_ids(context.get("manager_id"))

        if explicit_manager_ids:
            merged["manager_ids"] = explicit_manager_ids
        elif isinstance(context.get("manager_name"), str):
            matched_ids = _normalize_manager_ids(
                self._match_manager_ids(str(context["manager_name"]))
            )
            if matched_ids:
                merged["manager_ids"] = matched_ids
                merged["manager_names"] = [str(context["manager_name"])]

        explicit_cusips = context.get("cusips")
        if isinstance(explicit_cusips, list):
            merged["cusips"] = [str(cusip).strip().upper() for cusip in explicit_cusips if cusip]

        explicit_date_range = self._parse_date_range(context.get("date_range"))
        if explicit_date_range is not None:
            merged["date_range"] = explicit_date_range
        return merged

    def _campaign_context(self, conn: Any, entities: dict[str, Any]) -> tuple[str, list[Evidence]]:
        sections: list[str] = []
        sources: list[Evidence] = []
        date_range = self._parse_date_range(entities.get("date_range"))
        filed_from = filed_to = None
        if date_range:
            try:
                filed_from, filed_to = (dt.date.fromisoformat(value) for value in date_range)
            except ValueError:
                filed_from = filed_to = None
        for manager_id in entities.get("manager_ids") or [None]:
            campaigns = []
            for target in entities.get("cusips") or [None]:
                campaigns.extend(
                    query_activism_campaigns(
                        conn,
                        manager_id=int(manager_id) if manager_id is not None else None,
                        target_identifier=target,
                        filed_from=filed_from,
                        filed_to=filed_to,
                        limit=5,
                    )
                )
            if not campaigns:
                sections.append(
                    f"No materialized campaign snapshot is available for manager_id={manager_id} in the selected scope."
                )
            for campaign in campaigns:
                timeline = query_activism_campaign_timeline(conn, campaign.campaign_id)
                excerpt = (
                    f"Campaign #{campaign.campaign_id}: {campaign.manager_name} / "
                    f"{campaign.target_company} ({campaign.target_identifier}); "
                    f"status={campaign.status}; latest ownership={campaign.latest_ownership_pct}; "
                    f"opened={campaign.first_filed}; latest={campaign.last_filed}; "
                    f"linked filings={campaign.filing_count}"
                )
                sections.append(excerpt)
                urls = list(dict.fromkeys(row.source_url for row in timeline if row.source_url))
                sources.append(
                    Evidence(
                        source_id=f"campaign:{campaign.campaign_id}",
                        source_type="activism_campaign",
                        type="activism_campaign",
                        locator={"campaign_id": campaign.campaign_id, "filing_urls": urls},
                        campaign_id=campaign.campaign_id,
                        campaign_status=campaign.status,
                        excerpt=excerpt,
                        description=excerpt,
                        method="table",
                        confidence=0.9,
                    )
                )
                for row in timeline:
                    text = f"Campaign #{campaign.campaign_id}: {row.event_date} {row.event_type}: {row.summary}; source={row.source_url or 'unavailable'}"
                    sections.append(text)
                    sources.append(
                        Evidence(
                            source_id=f"campaign:{campaign.campaign_id}:filing:{row.filing_id}:event:{row.event_id}",
                            source_type="activism_campaign_filing",
                            type="activism_campaign_filing",
                            locator={
                                "campaign_id": campaign.campaign_id,
                                "filing_id": row.filing_id,
                                "filing_url": row.source_url,
                            },
                            campaign_id=campaign.campaign_id,
                            campaign_status=campaign.status,
                            excerpt=text,
                            description=text,
                            method="table",
                            confidence=0.9,
                        )
                    )
        return "\n".join(sections), sources

    def _structured_search(self, entities: dict[str, Any]) -> tuple[str, list[Evidence]]:
        """Build compact structured context from holdings, filings, news, and activism tables."""
        conn, should_close = acquire_connection(self.db)
        context_sections: list[str] = []
        sources: list[Evidence] = []
        manager_ids = [int(manager_id) for manager_id in entities.get("manager_ids", [])]
        cusips = [str(cusip) for cusip in entities.get("cusips", [])]
        date_range = self._parse_date_range(entities.get("date_range"))
        ph = get_placeholder(conn)
        id_column = resolve_manager_id_column(conn)
        try:
            if entities.get("campaign_requested"):
                return self._campaign_context(conn, entities)
            if manager_ids:
                placeholders = ",".join(ph for _ in manager_ids)
                manager_rows = conn.execute(
                    f"SELECT {id_column}, name, cik FROM managers WHERE {id_column} IN ({placeholders})",
                    tuple(manager_ids),
                ).fetchall()
                if manager_rows:
                    lines = [
                        f"Manager {row[1]} (manager_id={row[0]}, cik={row[2] or 'n/a'})"
                        for row in manager_rows
                    ]
                    context_sections.append("Managers:\n" + "\n".join(lines))

                filing_params: list[Any] = list(manager_ids)
                filing_where = f"manager_id IN ({placeholders})"
                if date_range is not None:
                    filing_where += f" AND filed_date BETWEEN {ph} AND {ph}"
                    filing_params.extend(date_range)
                filing_rows = conn.execute(
                    f"SELECT filing_id, type, filed_date, url FROM filings WHERE {filing_where} "
                    "ORDER BY filed_date DESC LIMIT 5",
                    tuple(filing_params),
                ).fetchall()
                if filing_rows:
                    lines = [f"Filing {row[0]}: {row[1]} filed {row[2]}" for row in filing_rows]
                    context_sections.append("Recent filings:\n" + "\n".join(lines))
                    for filing_id, filing_type, filed_date, url in filing_rows:
                        description = f"{filing_type} filed {filed_date}"
                        sources.append(
                            Evidence(
                                source_id=f"filing:{filing_id}",
                                source_type="filing",
                                type="filing",
                                locator={"filing_id": int(filing_id), "url": url},
                                excerpt=description,
                                method="table",
                                confidence=0.85,
                                description=description,
                                filing_id=int(filing_id),
                                filing_url=url,
                            )
                        )

                holding_params: list[Any] = list(manager_ids)
                holding_where = f"f.manager_id IN ({placeholders})"
                if date_range is not None:
                    holding_where += f" AND f.filed_date BETWEEN {ph} AND {ph}"
                    holding_params.extend(date_range)
                visible, visible_params = holdings_visibility_sql(conn)
                holding_where += f" AND {visible}"
                holding_params.extend(visible_params)
                holding_columns = get_table_columns(conn, "holdings")
                filing_columns = get_table_columns(conn, "filings")
                holding_id_column = (
                    "h.id"
                    if "holding_id" not in holding_columns and "id" in holding_columns
                    else "h.holding_id"
                )
                metadata_columns = {
                    "period_end": "f.period_end" if "period_end" in filing_columns else "NULL",
                    **{
                        name: f"h.{name}" if name in holding_columns else "NULL"
                        for name in ("knowledge_time", "superseded_at", "version")
                    },
                }
                metadata_select = ", ".join(metadata_columns.values())
                holding_rows = conn.execute(
                    "SELECT h.cusip, h.name_of_issuer, h.shares, h.value_usd, f.manager_id, "
                    f"{holding_id_column}, h.filing_id, f.url, f.filed_date, {metadata_select} "
                    "FROM holdings h JOIN filings f ON f.filing_id = h.filing_id "
                    f"WHERE {holding_where} "
                    f"ORDER BY f.filed_date DESC, {holding_id_column} DESC LIMIT 8",
                    tuple(holding_params),
                ).fetchall()
                if holding_rows:
                    lines = []
                    for (
                        cusip,
                        issuer,
                        shares,
                        value,
                        manager_id,
                        holding_id,
                        filing_id,
                        url,
                        filed_date,
                        *metadata,
                    ) in holding_rows:
                        source_id = f"holding:{holding_id}:filing:{filing_id}"
                        citation = source_id if url else f"{source_id}, filing URL unavailable"
                        line = (
                            f"Holding {issuer} ({cusip or 'n/a'}): shares={shares}, "
                            f"value_usd={value} [{citation}]"
                        )
                        lines.append(line)
                        locator = {
                            "holding_id": int(holding_id),
                            "filing_id": int(filing_id),
                            "manager_id": int(manager_id),
                            "url": url,
                            "filed_date": str(filed_date) if filed_date is not None else None,
                            **{
                                name: value.isoformat() if isinstance(value, dt.date) else value
                                for name, value in zip(metadata_columns, metadata, strict=True)
                            },
                        }
                        sources.append(
                            Evidence(
                                source_id=source_id,
                                source_type="holding",
                                type="holding",
                                locator=locator,
                                filing_url=url,
                                excerpt=line,
                                method="table",
                                confidence=0.85,
                                description=line,
                            )
                        )
                    context_sections.append("Latest holdings:\n" + "\n".join(lines))

                if self._table_exists(conn, "news_items"):
                    news_params: list[Any] = list(manager_ids)
                    news_where = f"manager_id IN ({placeholders})"
                    if date_range is not None:
                        if is_sqlite(conn):
                            news_where += (
                                f" AND date(published_at) BETWEEN date({ph}) AND date({ph})"
                            )
                        else:
                            news_where += f" AND published_at::date BETWEEN {ph} AND {ph}"
                        news_params.extend(date_range)
                    news_rows = conn.execute(
                        f"SELECT headline, published_at, url, news_id FROM news_items WHERE {news_where} "
                        "ORDER BY published_at DESC LIMIT 5",
                        tuple(news_params),
                    ).fetchall()
                    if news_rows:
                        lines = [f"{row[1]}: {row[0]}" for row in news_rows]
                        context_sections.append("Recent news:\n" + "\n".join(lines))
                        for headline, published_at, url, news_id in news_rows:
                            headline_text = str(headline)
                            description = f"Published {published_at}"
                            sources.append(
                                Evidence(
                                    source_id=f"news:{headline_text}",
                                    source_type="news",
                                    type="news",
                                    locator={"news_id": news_id, "url": url},
                                    excerpt=headline_text,
                                    method="table",
                                    confidence=0.8,
                                    description=description,
                                    news_reference=headline,
                                    url=url,
                                )
                            )

                if self._table_exists(conn, "activism_filings"):
                    activism_params: list[Any] = list(manager_ids)
                    activism_where = f"manager_id IN ({placeholders})"
                    if date_range is not None:
                        activism_where += f" AND filed_date BETWEEN {ph} AND {ph}"
                        activism_params.extend(date_range)
                    activism_rows = conn.execute(
                        f"SELECT subject_company, filing_type, filed_date, url FROM activism_filings "
                        f"WHERE {activism_where} ORDER BY filed_date DESC LIMIT 5",
                        tuple(activism_params),
                    ).fetchall()
                    if activism_rows:
                        lines = [f"{row[1]} on {row[0]} filed {row[2]}" for row in activism_rows]
                        context_sections.append("Activism filings:\n" + "\n".join(lines))
                        for subject_company, filing_type, filed_date, url in activism_rows:
                            excerpt = f"{filing_type} for {subject_company} filed {filed_date}"
                            sources.append(
                                Evidence(
                                    source_id=f"activism:{subject_company}:{filed_date}",
                                    source_type="activism_filing",
                                    type="activism_filing",
                                    locator={"filing_url": url},
                                    excerpt=excerpt,
                                    method="table",
                                    confidence=0.8,
                                    description=excerpt,
                                    filing_url=url,
                                )
                            )

            if cusips and self._table_exists(conn, "crowded_trades"):
                placeholders = ",".join(ph for _ in cusips)
                crowded_params: list[Any] = list(cusips)
                crowded_where = f"cusip IN ({placeholders})"
                if date_range is not None:
                    crowded_where += f" AND report_date BETWEEN {ph} AND {ph}"
                    crowded_params.extend(date_range)
                cusip_rows = conn.execute(
                    f"SELECT cusip, name_of_issuer, manager_count, total_value_usd, report_date, "
                    f"crowd_id FROM crowded_trades WHERE {crowded_where} "
                    "ORDER BY report_date DESC LIMIT 5",
                    tuple(crowded_params),
                ).fetchall()
                if cusip_rows:
                    lines = []
                    for cusip, issuer, count, value, report_date, crowd_id in cusip_rows:
                        line = f"Crowded trade {issuer} ({cusip}): managers={count}, total_value_usd={value}, report_date={report_date}"
                        lines.append(line)
                        sources.append(
                            Evidence(
                                source_id=f"crowded_trade:{crowd_id}",
                                source_type="crowded_trade",
                                type="crowded_trade",
                                locator={
                                    "crowd_id": int(crowd_id),
                                    "cusip": str(cusip),
                                    "report_date": str(report_date),
                                },
                                excerpt=line,
                                method="table",
                                confidence=0.8,
                                description=line,
                            )
                        )
                    context_sections.append("Crowded trades:\n" + "\n".join(lines))

            if not context_sections:
                context_sections.append("Structured data: no directly matching rows found.")
            return "\n\n".join(context_sections), sources
        finally:
            if should_close:
                conn.close()

    def _document_context(self, documents: list[dict[str, Any]]) -> tuple[str, list[Evidence]]:
        lines: list[str] = []
        sources: list[Evidence] = []
        for document in documents:
            snippet = str(document.get("content", "")).strip().replace("\n", " ")[:400]
            doc_id = str(document.get("doc_id") or "")
            description = str(document.get("filename") or document.get("kind") or "document")
            lines.append(
                f"doc {document.get('doc_id')}: {document.get('filename') or document.get('kind') or 'document'} | {snippet}"
            )
            sources.append(
                Evidence(
                    source_id=doc_id,
                    source_type="document",
                    type="document",
                    locator={"doc_id": doc_id},
                    excerpt=snippet,
                    method="text",
                    confidence=0.9,
                    description=description,
                    document_id=document.get("doc_id"),
                )
            )
        return "\n".join(lines) if lines else "No relevant document excerpts found.", sources

    def _confidence(self, evidence: list[Evidence]) -> str:
        if not evidence:
            return "low"
        best = max(item.confidence for item in evidence)
        if best >= 0.85 and len(evidence) >= 2:
            return "high"
        if best >= 0.65:
            return "medium"
        return "low"

    def _invoke_llm(self, prompt: str) -> tuple[str, str | None]:
        if self.llm is None:
            return (
                "I do not have enough configured LLM context to answer beyond the retrieved sources.",
                None,
            )

        config = build_langsmith_metadata(operation="rag-search")
        response = None
        if hasattr(self.llm, "invoke"):
            try:
                response = self.llm.invoke(prompt, config=config)
            except TypeError:
                response = self.llm.invoke(prompt)
        elif callable(self.llm):
            response = self.llm(prompt)
        else:
            raise TypeError("Configured LLM does not support invoke()")

        trace_url = derive_langsmith_trace_url(extract_trace_id(response))
        if isinstance(response, str):
            return response, trace_url
        if hasattr(response, "content"):
            return str(response.content), trace_url
        return str(response), trace_url

    def run(self, question: str, context: dict[str, Any] | None = None) -> dict[str, Any]:
        """Run vector retrieval and structured retrieval, then answer with source attribution."""
        guard_input(question)
        guard_context_values(context)
        entities = self._merge_context(self._entity_extraction(question), context)
        campaign_requested = bool(re.search(r"\bcampaigns?\b", question, re.I))
        entities["campaign_requested"] = campaign_requested
        structured_context, structured_sources = self._structured_search(entities)
        if campaign_requested and not structured_sources:
            return RAGSearchResult(
                answer="No materialized campaign snapshot is available for the selected scope.",
                campaign_snapshot_status="unavailable",
            ).model_dump()
        manager_ids = _normalize_manager_ids(entities.get("manager_ids"))
        vector_kwargs: dict[str, Any] = {"k": 5}
        if len(manager_ids) > 1:
            vector_kwargs["manager_ids"] = manager_ids
        else:
            vector_kwargs["manager_id"] = manager_ids[0] if manager_ids else None
        documents = [] if campaign_requested else self._vector_search(question, **vector_kwargs)
        document_context, document_sources = self._document_context(documents)
        all_sources = document_sources + structured_sources
        confidence = self._confidence(all_sources)

        if not documents and not structured_sources:
            return RAGSearchResult(
                answer="I do not have enough context in the indexed documents or database records to answer that question.",
                sources=[],
                confidence="low",
                trace_url=None,
            ).model_dump()

        prompt = (
            f"{RAG_SYSTEM_PROMPT}\nQuestion: {question}\n\n"
            f"--- Document excerpts (vector search results) ---\n{document_context}\n\n"
            f"--- Structured data (database query results) ---\n{structured_context}\n"
        )
        answer, trace_url = self._invoke_llm(prompt)
        result = RAGSearchResult(
            answer=answer,
            sources=all_sources,
            confidence=confidence,
            trace_url=trace_url,
            campaign_snapshot_status="available" if campaign_requested else None,
        )
        return result.model_dump()
