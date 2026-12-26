# Issue #2056: period_end Insert Dependency - Deliberate Break Proof

## Purpose
Demonstrates that the `period_end` field must be stored in the filings table for `_select_authoritative_filings` in `diff_holdings.py` to work correctly. Without `period_end`, all filings have NULL period values, which are filtered out by the authoritative filings selector (line 74-75: `if period_key is None: continue`), resulting in an empty authoritative list and the error "Manager not found or has no filings" from `diff_holdings.py:124`.

## Deliberate Break Setup
Temporarily edit `etl/edgar_flow.py` `_upsert_filing_legacy` to omit `period_end` from the SQLite `insert_columns` path by dropping it from the `values` dict before `insert_columns` is built.

### Edit Applied
File: `etl/edgar_flow.py`, lines 207-216

**Before:**
```python
values: dict[str, Any] = {
    "manager_id": manager_id,
    "type": filing_type,
    "filed_date": filed_date,
    "period_end": period_end,
    "source": "edgar",
    "raw_key": raw_key,
    "storage_key": raw_key,
    "parsed_payload": payload,
}
```

**After (deliberate break):**
```python
values: dict[str, Any] = {
    "manager_id": manager_id,
    "type": filing_type,
    "filed_date": filed_date,
    "source": "edgar",
    "raw_key": raw_key,
    "storage_key": raw_key,
    "parsed_payload": payload,
}
```

## Test Run: With Deliberate Break (FAIL)

### Command
```bash
python -m pytest -q tests/test_edgar_flow.py::test_fetch_and_store_then_diff_holdings_with_period_end
```

### Output
```
F                                                                        [100%]
=================================== FAILURES ===================================
___________ test_fetch_and_store_then_diff_holdings_with_period_end ___________

tmp_path = PosixPath('/Users/teacher/.codex/orchestrator/agent-runtime/vibe/tmp/pytest-of-teacher/pytest-910/test_fetch_and_store_then_diff0')
monkeypatch = <_pytest.monkeypatch.MonkeyPatch object at 0x3379ea2a0>

    @pytest.mark.asyncio
    async def test_fetch_and_store_then_diff_holdings_with_period_end(tmp_path, monkeypatch):
        ...
        # Now try to diff holdings
        import diff_holdings as dh

>       result = dh.diff_holdings(1, str(db_path))
                 ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

tests/test_edgar_flow.py:879: 
_ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _
diff_holdings.py:198: in diff_holdings
    _fetch_latest_sets(resolved, conn)

manager_id = 1, conn = <sqlite3.Connection object at 0x3379d4e50>, as_of = None

    def _fetch_latest_sets(
        manager_id: int, conn: Any, as_of: date | datetime | None = None
    ) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
        """Fetch holdings keyed by CUSIP for the latest two authoritative periods.

        Returns ``(current, prior)`` where each is
        ``{cusip: {"shares": int|None, "value_usd": float|None, "name_of_issuer": str|None}}``.
        """
        authoritative = (
            _select_authoritative_filings(manager_id, conn)
            if as_of is None
            else _select_authoritative_filings(manager_id, conn, as_of)
        )
        if not authoritative:
>           raise SystemExit("Manager not found or has no filings")
E           SystemExit: Manager not found or has no filings

diff_holdings.py:124: SystemExit
=============================== short test summary ============================
FAILED tests/test_edgar_flow.py::test_fetch_and_store_then_diff_holdings_with_period_end - SystemExit: Manager not found or has no filings
```

**Exit code: 1**

## Test Run: After Reverting Edit (PASS)

### Command
```bash
python -m pytest -q tests/test_edgar_flow.py::test_fetch_and_store_then_diff_holdings_with_period_end
```

### Output
```
.        [100%]
```

**Exit code: 0**

## Conclusion
The deliberate break confirms that `period_end` must be stored in the filings table. When omitted from the SQLite insert path, filings have NULL period values, which are filtered out by `_select_authoritative_filings`, resulting in the "Manager not found or has no filings" error from `diff_holdings.py:124`. The current implementation correctly includes `period_end` in the upsert, and the COALESCE logic (`COALESCE(excluded.period_end, filings.period_end)`) preserves existing period_end values on conflict, even when the incoming value is NULL.
