"""EDGAR adapter for 13F and activism filing ingestion."""

from __future__ import annotations

import asyncio
import logging
import os
import re
from collections.abc import Iterable, Mapping
from decimal import Decimal
from time import monotonic
from typing import Any
from xml.etree import ElementTree as ET

import httpx

from utils.numeric import parse_finite_float

from .base import tracked_call

USER_AGENT = os.getenv("EDGAR_UA", "manager-intel/0.1")
BASE_URL = "https://data.sec.gov"
EFTS_URL = "https://efts.sec.gov/LATEST/search-index"
DEFAULT_FORM_TYPES = ["13F-HR", "13F-HR/A"]
THIRTEEN_F_FORMS = {"13F-HR", "13F-HR/A", "13-F"}
ACTIVISM_FORMS = {"SC 13D", "SC 13D/A", "SC 13G", "SC 13G/A"}
logger = logging.getLogger(__name__)


def _parse_edgar_min_request_interval(raw: str | None) -> float:
    try:
        # Keep the upper bound conservative enough to catch poisoned config while allowing
        # deliberately slow SEC pacing in local/operator environments.
        parsed = parse_finite_float(raw or "0.11", min_value=0.0, max_value=10.0, allow_none=False)
    except (TypeError, ValueError):
        logger.warning("Invalid EDGAR_MIN_REQUEST_INTERVAL; using default", extra={"value": raw})
        return 0.11
    if parsed is None:  # Defensive only; allow_none=False should already reject this.
        logger.warning("Missing EDGAR_MIN_REQUEST_INTERVAL; using default", extra={"value": raw})
        return 0.11
    return parsed


EDGAR_MIN_REQUEST_INTERVAL: float = _parse_edgar_min_request_interval(
    os.getenv("EDGAR_MIN_REQUEST_INTERVAL")
)
_last_edgar_request_at: float | None = None
_edgar_request_lock = asyncio.Lock()


async def _request_with_retry(
    client: httpx.AsyncClient,
    url: str,
    headers: dict[str, str],
    *,
    source: str,
    max_retries: int = 3,
    params: dict[str, str] | None = None,
) -> httpx.Response:
    global _last_edgar_request_at

    async with _edgar_request_lock:
        if _last_edgar_request_at is not None and EDGAR_MIN_REQUEST_INTERVAL > 0:
            elapsed = monotonic() - _last_edgar_request_at
            if elapsed < EDGAR_MIN_REQUEST_INTERVAL:
                await asyncio.sleep(EDGAR_MIN_REQUEST_INTERVAL - elapsed)
        _last_edgar_request_at = monotonic()

    for attempt in range(1, max_retries + 1):
        try:
            async with tracked_call(source, url) as log:
                if params is None:
                    response = await client.get(url, headers=headers)
                else:
                    response = await client.get(url, headers=headers, params=params)
                log(response)
            response.raise_for_status()
            return response
        except (httpx.RequestError, httpx.HTTPStatusError) as exc:
            if attempt >= max_retries:
                logger.error(
                    "EDGAR request failed after retries",
                    extra={"url": url, "attempts": attempt},
                    exc_info=exc,
                )
                raise
            wait = 0.5 * attempt
            logger.warning(
                "EDGAR request failed; retrying",
                extra={"url": url, "attempt": attempt, "max_retries": max_retries},
            )
            await asyncio.sleep(wait)
    raise RuntimeError("EDGAR request retry loop ended unexpectedly")


def _normalize_form_type(form_type: str) -> str:
    normalized = re.sub(r"\s+", " ", form_type.strip().upper())
    if normalized == "13-F":
        return "13F-HR"
    return normalized


def _is_13f_form(form_type: str) -> bool:
    return _normalize_form_type(form_type) in THIRTEEN_F_FORMS


def _is_activism_form(form_type: str) -> bool:
    return _normalize_form_type(form_type) in ACTIVISM_FORMS


def _parse_int_field(value: Any) -> int:
    if value is None:
        return 0
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value)
    if isinstance(value, Decimal):
        return int(value)
    cleaned = str(value).strip().replace(",", "")
    if not cleaned:
        return 0
    try:
        return int(cleaned)
    except ValueError:
        return int(Decimal(cleaned))


def _coalesce_mapping_value(row: Mapping[str, Any], *keys: str) -> Any:
    for key in keys:
        if key in row and row[key] not in (None, ""):
            return row[key]
    return None


def _iter_table_records(table: Any) -> Iterable[Mapping[str, Any]]:
    if hasattr(table, "to_dict"):
        records = table.to_dict(orient="records")
        if isinstance(records, list):
            return [record for record in records if isinstance(record, Mapping)]
    if isinstance(table, Iterable) and not isinstance(table, (str, bytes, Mapping)):
        return [record for record in table if isinstance(record, Mapping)]
    return ()


def _normalize_13f_rows_from_table(table: Any) -> list[dict[str, int | str]]:
    rows: list[dict[str, int | str]] = []
    for record in _iter_table_records(table):
        rows.append(
            {
                "nameOfIssuer": str(
                    _coalesce_mapping_value(record, "Issuer", "nameOfIssuer", "name", "issuer")
                    or ""
                ),
                "cusip": str(_coalesce_mapping_value(record, "Cusip", "cusip", "CUSIP") or ""),
                "value": _parse_int_field(_coalesce_mapping_value(record, "Value", "value")),
                "sshPrnamt": _parse_int_field(
                    _coalesce_mapping_value(
                        record,
                        "SharesPrnAmount",
                        "Shares",
                        "sshPrnamt",
                        "shares",
                    )
                ),
            }
        )
    return rows


def _xml_local_name(tag: str) -> str:
    return tag.rsplit("}", 1)[-1].strip().lower()


def _normalize_13f_amendment_type(raw_value: str | None) -> str | None:
    if not raw_value:
        return None
    normalized = " ".join(raw_value.replace("_", " ").replace("-", " ").strip().upper().split())
    if normalized in {"NEW HOLDINGS", "RESTATEMENT"}:
        return normalized
    return None


def parse_13f_amendment_type(raw: str) -> str | None:
    """Extract normalized 13F ``<amendmentType>`` (``NEW HOLDINGS`` or ``RESTATEMENT``)."""
    if not raw or not isinstance(raw, str):
        return None
    try:
        root = ET.fromstring(raw.strip())
    except ET.ParseError:
        match = re.search(
            r"<(?:[A-Za-z0-9_.-]+:)?amendmentType\b[^>]*>\s*([^<]+?)\s*</(?:[A-Za-z0-9_.-]+:)?amendmentType>",
            raw,
            flags=re.IGNORECASE,
        )
        return _normalize_13f_amendment_type(match.group(1)) if match else None
    for elem in root.iter():
        if _xml_local_name(str(elem.tag)) == "amendmenttype" and elem.text:
            normalized = _normalize_13f_amendment_type(elem.text)
            if normalized is not None:
                return normalized
    return None


def _legacy_parse_13f(raw: str) -> list[dict[str, int | str]]:
    root = ET.fromstring(raw)
    rows: list[dict[str, int | str]] = []
    for info in root.findall(".//infoTable"):
        rows.append(
            {
                "nameOfIssuer": (info.findtext("nameOfIssuer") or ""),
                "cusip": (info.findtext("cusip") or ""),
                "value": int(info.findtext("value") or 0),
                "sshPrnamt": int(info.findtext("shrsOrPrnAmt/sshPrnamt") or 0),
            }
        )
    return rows


class _EdgartoolsSetupError(RuntimeError):
    """Raised when edgartools is unavailable or lacks the expected parser API."""


def _parse_13f_with_edgartools(raw: str) -> list[dict[str, int | str]]:
    """Parse 13F information tables through edgartools, preserving our row contract."""
    try:
        from edgar.thirteenf import ThirteenF
    except ImportError as exc:
        raise _EdgartoolsSetupError("edgartools is required for primary 13F parsing") from exc

    parse_infotable_xml = getattr(ThirteenF, "parse_infotable_xml", None)
    if parse_infotable_xml is None:
        raise _EdgartoolsSetupError("edgartools ThirteenF parser is missing parse_infotable_xml")

    table = parse_infotable_xml(raw)
    return _normalize_13f_rows_from_table(table)


def _normalize_filed_date(raw_value: str | None) -> str | None:
    if not raw_value:
        return None
    value = raw_value.strip()
    if len(value) >= 10 and value[4] == "-" and value[7] == "-":
        return value[:10]
    match = re.search(r"(\d{8})", value)
    if match:
        digits = match.group(1)
        return f"{digits[:4]}-{digits[4:6]}-{digits[6:]}"
    return None


def _extract_accession(raw_value: str | None) -> str | None:
    if not raw_value:
        return None
    cleaned = raw_value.strip()
    match = re.search(r"(\d{10}-\d{2}-\d{6})", cleaned)
    if match:
        return match.group(1)
    digits = re.sub(r"\D", "", cleaned)
    if len(digits) == 18:
        return f"{digits[:10]}-{digits[10:12]}-{digits[12:]}"
    return cleaned or None


def _extract_efts_hits(payload: dict[str, object]) -> list[dict[str, object]]:
    hits = payload.get("hits")
    if isinstance(hits, dict):
        nested_hits = hits.get("hits")
        if isinstance(nested_hits, list):
            return [item for item in nested_hits if isinstance(item, dict)]
    if isinstance(hits, list):
        return [item for item in hits if isinstance(item, dict)]
    filings = payload.get("filings")
    if isinstance(filings, list):
        return [item for item in filings if isinstance(item, dict)]
    return []


def _json_mapping(payload: Any) -> Mapping[str, object]:
    if isinstance(payload, Mapping):
        return payload
    return {}


def _json_iterable(payload: Any) -> Iterable[object]:
    if isinstance(payload, Iterable) and not isinstance(payload, (str, bytes, Mapping)):
        return payload
    return ()


def _efts_hit_to_filing(hit: dict[str, object], cik: str) -> dict[str, str] | None:
    raw_source = hit.get("_source")
    source: Mapping[str, Any] = _json_mapping(raw_source) if raw_source is not None else hit
    form = str(source.get("formType") or source.get("form") or "").strip()
    filed = _normalize_filed_date(
        str(source.get("filedAt") or source.get("filed") or source.get("filed_date") or "")
    )
    accession = _extract_accession(
        str(
            source.get("adsh")
            or source.get("accessionNo")
            or source.get("accessionNumber")
            or source.get("accession")
            or ""
        )
    )
    url = str(
        source.get("primaryDocUrl")
        or source.get("linkToHtml")
        or source.get("linkToTxt")
        or source.get("linkToFilingDetails")
        or source.get("url")
        or ""
    ).strip()
    period = str(
        source.get("periodOfReport") or source.get("period") or source.get("reportDate") or ""
    ).strip()
    if not form or not filed:
        return None
    filing: dict[str, str] = {
        "accession": accession or "",
        "cik": str(source.get("cik") or cik),
        "filed": filed,
        "form": form,
    }
    if period:
        filing["period_end"] = period
    if url:
        filing["url"] = url
    return filing


async def _search_efts_filings(
    client: httpx.AsyncClient,
    *,
    cik: str,
    since: str,
    headers: dict[str, str],
    manager_name: str | None,
    form_types: list[str],
) -> list[dict[str, str]]:
    response = await _request_with_retry(
        client,
        EFTS_URL,
        headers,
        source="edgar",
        params={
            "q": "",
            "dateRange": "custom",
            "startdt": since,
            "forms": ",".join(form_types),
            "entityName": manager_name or cik,
        },
    )
    filings: list[dict[str, str]] = []
    payload = _json_mapping(response.json())
    for hit in _extract_efts_hits(dict(payload)):
        filing = _efts_hit_to_filing(hit, cik)
        if filing is not None:
            filings.append(filing)
    return filings


def _unique_filings(filings: list[dict[str, str]]) -> list[dict[str, str]]:
    seen: set[tuple[str, str, str]] = set()
    unique: list[dict[str, str]] = []
    for filing in filings:
        key = (
            str(filing.get("accession") or ""),
            str(filing.get("url") or ""),
            _normalize_form_type(str(filing.get("form") or "")),
        )
        if key in seen:
            continue
        seen.add(key)
        unique.append(filing)
    return unique


async def list_new_filings(
    cik: str,
    since: str,
    form_types: list[str] | None = None,
    manager_name: str | None = None,
) -> list[dict[str, str]]:
    """Return EDGAR filings newer than ``since`` (YYYY-MM-DD)."""
    requested_forms = [_normalize_form_type(form) for form in (form_types or DEFAULT_FORM_TYPES)]
    headers = {"User-Agent": USER_AGENT, "Accept": "application/json"}
    filings: list[dict[str, str]] = []

    async with httpx.AsyncClient() as client:
        if any(_is_13f_form(form) for form in requested_forms):
            url = f"{BASE_URL}/submissions/CIK{cik.zfill(10)}.json"
            response = await _request_with_retry(client, url, headers, source="edgar")
            payload = _json_mapping(response.json())
            filings_data = _json_mapping(payload.get("filings"))
            recent = _json_mapping(filings_data.get("recent"))
            forms = _json_iterable(recent.get("form"))
            dates = _json_iterable(recent.get("filingDate"))
            accessions = _json_iterable(recent.get("accessionNumber"))
            periods = _json_iterable(recent.get("reportDate"))
            for idx, (form, filed, accession) in enumerate(
                zip(forms, dates, accessions, strict=False)
            ):
                normalized = _normalize_form_type(str(form))
                if normalized in requested_forms and str(filed) > since:
                    filing_dict: dict[str, str] = {
                        "accession": str(accession),
                        "cik": cik,
                        "filed": str(filed),
                        "form": normalized,
                    }
                    if idx < len(periods) and periods[idx]:
                        filing_dict["period_end"] = str(periods[idx])
                    filings.append(filing_dict)

        activism_forms = [form for form in requested_forms if _is_activism_form(form)]
        if activism_forms:
            filings.extend(
                await _search_efts_filings(
                    client,
                    cik=cik,
                    since=since,
                    headers=headers,
                    manager_name=manager_name,
                    form_types=activism_forms,
                )
            )

    filings = _unique_filings(filings)
    if not filings:
        raise UserWarning("No matching EDGAR filings found")
    return filings


async def download(filing: dict[str, str]) -> str:
    """Download a filing's primary document."""
    url = filing.get("url")
    if url:
        if url.startswith("/"):
            url = f"https://www.sec.gov{url}"
    else:
        accession = filing["accession"].replace("-", "")
        cik = filing["cik"].zfill(10)
        url = f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{accession}/primary_doc.xml"

    headers = {"User-Agent": USER_AGENT}
    async with httpx.AsyncClient() as client:
        response = await _request_with_retry(client, url, headers, source="edgar")
        return response.text


def _is_information_table_xml(raw: str) -> bool:
    try:
        root = ET.fromstring(raw.strip())
    except ET.ParseError:
        return False
    return _xml_local_name(str(root.tag)) == "informationtable"


def _is_13f_cover_page_only(raw: str) -> bool:
    try:
        root = ET.fromstring(raw.strip())
    except ET.ParseError:
        return False
    if _xml_local_name(str(root.tag)) != "edgarsubmission":
        return False
    return not any(_xml_local_name(str(elem.tag)) == "infotable" for elem in root.iter())


def _information_table_candidates(index_payload: Any) -> list[str]:
    directory = _json_mapping(_json_mapping(index_payload).get("directory"))
    names = [
        str(_json_mapping(item).get("name") or "") for item in _json_iterable(directory.get("item"))
    ]
    xml_names = [
        name for name in names if name.lower().endswith(".xml") and name != "primary_doc.xml"
    ]
    # SEC lets filers name the Information Table freely; try the conventional names first.
    preferred = [name for name in xml_names if "info" in name.lower()]
    return preferred + [name for name in xml_names if name not in preferred]


async def download_information_table(
    filing: dict[str, str], primary_document: str | None = None
) -> str | None:
    """Download a 13F filing's Information Table XML, the document that carries holdings.

    SEC serves the 13F cover page (``primary_doc.xml``, which carries ``amendmentType``)
    and the ``<informationTable>`` holdings as separate documents in the accession folder.
    When ``primary_document`` is given, only a cover page without holdings triggers a fetch.
    """
    if not _is_13f_form(str(filing.get("form") or "13F-HR")):
        return None
    if primary_document is not None and not _is_13f_cover_page_only(primary_document):
        return None
    accession = str(filing.get("accession") or "").replace("-", "")
    cik = str(filing.get("cik") or "")
    if not accession.isdigit() or not cik.isdigit():
        return None
    folder = f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{accession}"
    headers = {"User-Agent": USER_AGENT}
    async with httpx.AsyncClient() as client:
        index = await _request_with_retry(client, f"{folder}/index.json", headers, source="edgar")
        for name in _information_table_candidates(index.json()):
            response = await _request_with_retry(
                client, f"{folder}/{name}", headers, source="edgar"
            )
            if _is_information_table_xml(response.text):
                return response.text
    logger.warning(
        "13F Information Table not found in accession folder",
        extra={"cik": cik, "accession": filing.get("accession")},
    )
    return None


def _extract_label_value(raw_text: str, label: str) -> str | None:
    lines = [line.strip() for line in raw_text.splitlines() if line.strip()]
    normalized_label = re.sub(r"[^a-z0-9]+", "", label.lower())
    for idx, line in enumerate(lines):
        normalized_line = re.sub(r"[^a-z0-9]+", "", line.lower())
        if normalized_line == normalized_label and idx + 1 < len(lines):
            return lines[idx + 1].strip(" :")
        if normalized_line.startswith(normalized_label):
            suffix = re.sub(rf"^{re.escape(label)}\s*:?", "", line, flags=re.IGNORECASE).strip()
            if suffix:
                return suffix
    inline = re.search(rf"{re.escape(label)}\s*:?\s*([^\n\r]+)", raw_text, flags=re.IGNORECASE)
    if inline:
        return inline.group(1).strip()
    return None


def _extract_item_section(raw_text: str, item_number: int) -> str:
    pattern = re.compile(
        rf"ITEM\s+{item_number}\.?\s*(.*?)(?=ITEM\s+{item_number + 1}\.?|SIGNATURE|$)",
        flags=re.IGNORECASE | re.DOTALL,
    )
    match = pattern.search(raw_text)
    return match.group(1).strip() if match else ""


def _extract_first_match(raw_text: str, patterns: list[str]) -> str | None:
    for pattern in patterns:
        match = re.search(pattern, raw_text, flags=re.IGNORECASE | re.DOTALL)
        if match:
            return match.group(1).strip()
    return None


def _parse_int(value: str | None) -> int | None:
    if not value:
        return None
    digits = re.sub(r"[^\d]", "", value)
    return int(digits) if digits else None


def _parse_float(value: str | None) -> float | None:
    if not value:
        return None
    cleaned = value.replace("%", "").replace(",", " ").strip()
    match = re.search(r"\d+(?:\.\d+)?", cleaned)
    if not match:
        return None
    try:
        return parse_finite_float(match.group(0), min_value=0.0, max_value=100.0)
    except ValueError:
        return None


def _extract_group_members(item_two_text: str) -> list[str]:
    match = re.search(
        r"(?:Reporting Persons?|Group Members?)\s*:?\s*(.+)",
        item_two_text,
        flags=re.IGNORECASE,
    )
    if not match:
        return []
    raw_members = re.split(r"[;,]|\band\b", match.group(1))
    return [member.strip() for member in raw_members if member.strip()]


def parse_13d(raw_text: str) -> dict[str, object]:
    """Parse a Schedule 13D filing using line-based heuristics."""
    item_two = _extract_item_section(raw_text, 2)
    item_four = _extract_item_section(raw_text, 4)
    filed_date = _normalize_filed_date(
        _extract_first_match(raw_text, [r"FILED AS OF DATE\s*:?\s*(\d{8})"])
    )
    event_date = _normalize_filed_date(
        _extract_first_match(
            raw_text,
            [r"Date of Event Which Requires Filing of this Statement\s*:?\s*([0-9/\-]{8,10})"],
        )
    )
    return {
        "subject_company": _extract_label_value(raw_text, "Name of Issuer") or "",
        "cusip": re.sub(r"\s+", "", _extract_label_value(raw_text, "CUSIP Number") or "")[:9],
        "ownership_pct": _parse_float(
            _extract_first_match(
                raw_text,
                [
                    r"Percent of Class(?: Represented by Amount in Row \(\d+\))?\s*:?\s*([0-9][0-9., ]*%?)",
                    r"Percent of Class\s*:?\s*([0-9][0-9., ]*%?)",
                ],
            )
        ),
        "shares": _parse_int(
            _extract_first_match(
                raw_text,
                [
                    r"Amount Beneficially Owned(?: by Each Reporting Person)?(?: in Row \(\d+\))?\s*:?\s*([\d,]+)",
                    r"Amount Beneficially Owned\s*:?\s*([\d,]+)",
                ],
            )
        ),
        "group_members": _extract_group_members(item_two),
        "purpose_snippet": re.sub(r"\s+", " ", item_four).strip()[:500],
        "filed_date": filed_date,
        "event_date": event_date,
    }


def parse_13g(raw_text: str) -> dict[str, object]:
    """Parse a Schedule 13G filing using line-based heuristics."""
    filed_date = _normalize_filed_date(
        _extract_first_match(
            raw_text,
            [
                r"FILED AS OF DATE\s*:?\s*(\d{8})",
                r"Date of Event Which Requires Filing of this Statement\s*:?\s*([0-9/\-]{8,10})",
            ],
        )
    )
    return {
        "subject_company": _extract_label_value(raw_text, "Name of Issuer") or "",
        "cusip": re.sub(r"\s+", "", _extract_label_value(raw_text, "CUSIP Number") or "")[:9],
        "ownership_pct": _parse_float(
            _extract_first_match(
                raw_text,
                [
                    r"Percent of Class(?: Represented by Amount in Row \(\d+\))?\s*:?\s*([0-9][0-9., ]*%?)",
                    r"Percent of Class\s*:?\s*([0-9][0-9., ]*%?)",
                ],
            )
        ),
        "shares": _parse_int(
            _extract_first_match(
                raw_text,
                [
                    r"Amount Beneficially Owned(?: by Each Reporting Person)?(?: in Row \(\d+\))?\s*:?\s*([\d,]+)",
                    r"Amount Beneficially Owned\s*:?\s*([\d,]+)",
                ],
            )
        ),
        "filed_date": filed_date,
    }


async def parse(
    raw: str,
    form_type: str | None = None,
) -> list[dict[str, int | str]] | dict[str, object]:
    """Parse a filing payload into holdings rows or activism metadata."""
    if form_type and _is_activism_form(form_type):
        if "13D" in _normalize_form_type(form_type):
            return parse_13d(raw)
        return parse_13g(raw)

    try:
        return _parse_13f_with_edgartools(raw)
    except _EdgartoolsSetupError:
        logger.warning(
            "Falling back to legacy 13F parser after edgartools setup failure", exc_info=True
        )
        return _legacy_parse_13f(raw)
    except Exception:
        logger.warning("Falling back to legacy 13F XML parser", exc_info=True)
        return _legacy_parse_13f(raw)
