# Parser Regression Snapshots

Manager-Database keeps retained filing snapshots under
`tests/fixtures/filing_snapshots/` so parser changes can be checked without
live EDGAR, Companies House, SEDAR, or other network calls.

## Current Coverage

- `tests/fixtures/filing_snapshots/edgar_13f_prior_snapshot.xml` is a redacted
  EDGAR 13F XML snapshot exercised nightly by
  `tests/test_parser_snapshot_regression.py::test_edgar_parser_retained_prior_snapshot_fixture`
  via `edgar.parse`.
- `tests/fixtures/filing_snapshots/uk_companies_house_cs01_snapshot.pdf` retains
  the first page of an electronically filed Companies House CS01 PDF.
  `uk_companies_house_cs01_snapshot.provenance.txt` records the name and number
  substitutions, the removed filing reference and barcode, and the conversion
  from embedded font encoding to standard PDF text. The nightly test
  `test_uk_companies_house_parser_retained_cs01_pdf_snapshot_fixture` calls
  `uk.parse` on that file. This is separate from synthetic PDF bytes built in
  `tests/test_uk_adapter.py`.
- The corpus does not cover the original CS01 font encoding, AR01 PDFs, HTML
  filing layouts, or unsupported adapters (`adapters/canada.py`, `adapters/mas.py`).
- `.github/workflows/nightly.yml` runs `pytest -m nightly
  tests/test_parser_snapshot_regression.py -q` in the nightly lane.

## Adding Snapshots

1. Save snapshots in `tests/fixtures/filing_snapshots/` with a source and form
   type in the filename, for example `edgar_13f_<case>.xml`.
2. Keep the fixture small and deterministic. Include only the fields needed to
   prove the parser contract.
3. Redact manager names, issuer names, account identifiers, URLs, signatures,
   emails, phone numbers, and any non-public notes before committing.
4. Add or extend a parser regression test that reads the fixture from disk and
   asserts the parsed structured rows.
5. Mark the regression with `@pytest.mark.nightly` when it should run in the
   nightly lane.

The parser snapshot tests must not perform live network requests. Network-backed
adapter coverage belongs in separate integration tests with explicit credentials
or service fixtures.
