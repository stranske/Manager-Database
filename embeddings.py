"""Simple text embedding utilities for Stage 4."""

from __future__ import annotations

import hashlib
import heapq
import json
import math
import os
import sqlite3
from collections import Counter
from collections.abc import Collection
from typing import Any

from adapters.base import connect_db

MODEL: Any | None
PGVECTOR_DIMENSIONS = 384

if os.getenv("USE_SIMPLE_EMBED") == "1":
    MODEL = None
else:
    try:  # heavy optional dependency
        from sentence_transformers import SentenceTransformer

        MODEL = SentenceTransformer("all-MiniLM-L6-v2")
    except Exception:  # pragma: no cover - optional
        MODEL = None

try:  # optional PGVector integration
    from pgvector.psycopg import Vector, register_vector
except Exception:  # pragma: no cover - optional
    register_vector = None
    Vector = list  # type: ignore[misc]


def _simple_embed(text: str) -> list[float]:
    letters = Counter(c.lower() for c in text if c.isalpha())
    vec = [letters.get(chr(i + 97), 0) for i in range(26)]
    norm = sum(vec) or 1
    return [v / norm for v in vec]


def embed_text(text: str) -> list[float]:
    """Return an embedding for ``text``.

    Uses ``sentence-transformers`` if available and ``USE_SIMPLE_EMBED`` is not
    set; otherwise falls back to a letter-frequency vector for fast tests.
    """
    if os.getenv("USE_SIMPLE_EMBED") == "1" or MODEL is None:
        return _simple_embed(text)
    vec = MODEL.encode(text)
    return vec.tolist()


def _pgvector_embedding(text: str) -> list[float]:
    """Return an embedding that matches the Postgres documents vector width."""
    vec = embed_text(text)
    if len(vec) == PGVECTOR_DIMENSIONS:
        return vec
    if len(vec) > PGVECTOR_DIMENSIONS:
        return vec[:PGVECTOR_DIMENSIONS]
    return [*vec, *([0.0] * (PGVECTOR_DIMENSIONS - len(vec)))]


def _is_postgres_connection(conn: Any) -> bool:
    return not isinstance(conn, sqlite3.Connection)


def _sqlite_columns(conn: sqlite3.Connection, table: str) -> set[str]:
    pragma_table_info = "PRAGMA table_" + "info"
    rows = conn.execute(f"{pragma_table_info}({table})").fetchall()
    return {str(row[1]) for row in rows}


def _postgres_columns(conn: Any, table: str) -> set[str]:
    rows = conn.execute(
        (
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = current_schema() AND table_name = %s"
        ),
        (table,),
    ).fetchall()
    return {str(row[0]) for row in rows}


def _postgres_documents_contract(columns: set[str]) -> tuple[str, str]:
    id_col = "doc_id" if "doc_id" in columns else "id" if "id" in columns else ""
    text_col = "text" if "text" in columns else "content" if "content" in columns else ""
    required = {"embedding", "sha256"}
    missing = sorted(required - columns)
    if not id_col:
        missing.append("doc_id or id")
    if not text_col:
        missing.append("text or content")
    if missing:
        raise RuntimeError(
            "Postgres documents schema is not migrated; missing required columns: "
            + ", ".join(missing)
        )
    return id_col, text_col


def store_document(
    text: str,
    db_path: str | None = None,
    manager_id: int | None = None,
    kind: str = "note",
    filename: str | None = None,
    *,
    connection: Any | None = None,
) -> int:
    """Store text and its embedding in the documents table.

    Args:
        text: Document text content
        db_path: Database path (optional, uses default)
        manager_id: FK to managers table (optional)
        kind: Document type ('memo', 'note', 'pdf', 'filing_text')
        filename: Original filename (optional)
        connection: Existing connection; caller owns commit, rollback and close.
            When supplied, db_path is not used to open another connection.

    Returns:
        doc_id of the inserted/existing document
    """
    if connection is not None:
        return _store_document_on_connection(text, connection, manager_id, kind, filename)
    conn = connect_db(db_path)
    try:
        doc_id = _store_document_on_connection(text, conn, manager_id, kind, filename)
        conn.commit()
        return doc_id
    finally:
        conn.close()


def _store_document_on_connection(
    text: str,
    conn: Any,
    manager_id: int | None,
    kind: str,
    filename: str | None,
) -> int:
    is_pg = _is_postgres_connection(conn)
    sha256 = hashlib.sha256(text.encode("utf-8")).hexdigest()
    if is_pg:
        if register_vector:
            register_vector(conn)
        columns = _postgres_columns(conn, "documents")
        id_col, text_col = _postgres_documents_contract(columns)
        emb_vec = _pgvector_embedding(text)
        emb = Vector(emb_vec) if register_vector else emb_vec
        insert_cols: list[str] = []
        insert_values: list[Any] = []
        if "manager_id" in columns:
            insert_cols.append("manager_id")
            insert_values.append(manager_id)
        if "kind" in columns:
            insert_cols.append("kind")
            insert_values.append(kind)
        if "filename" in columns:
            insert_cols.append("filename")
            insert_values.append(filename)
        if "sha256" in columns:
            insert_cols.append("sha256")
            insert_values.append(sha256)
        insert_cols.append(text_col)
        insert_values.append(text)
        insert_cols.append("embedding")
        insert_values.append(emb)
        placeholders = ",".join("%s" for _ in insert_cols)
        result = conn.execute(
            (
                f"INSERT INTO documents({', '.join(insert_cols)}) "
                f"VALUES ({placeholders}) "
                "ON CONFLICT (sha256) WHERE sha256 IS NOT NULL DO NOTHING "
                f"RETURNING {id_col}"
            ),
            tuple(insert_values),
        )
        row = result.fetchone()
        if row is not None:
            doc_id = int(row[0])
        else:
            existing = conn.execute(
                f"SELECT {id_col} FROM documents WHERE sha256 = %s",
                (sha256,),
            ).fetchone()
            if existing is None:
                raise RuntimeError("Failed to insert or resolve existing document")
            doc_id = int(existing[0])
    else:
        sqlite_pk = "INTEGER PRIMARY KEY " + "AUTO" + "INCREMENT"
        conn.execute(f"""CREATE TABLE IF NOT EXISTS documents (
                doc_id {sqlite_pk},
                manager_id INTEGER,
                kind TEXT NOT NULL DEFAULT 'note',
                filename TEXT,
                sha256 TEXT,
                text TEXT,
                embedding TEXT,
                created_at TEXT DEFAULT (datetime('now'))
            )""")
        columns = _sqlite_columns(conn, "documents")
        id_col = "doc_id" if "doc_id" in columns else "id"
        text_col = "text" if "text" in columns else "content"
        if "sha256" in columns:
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_documents_sha256_unique "
                "ON documents (sha256) WHERE sha256 IS NOT NULL"
            )
        emb = json.dumps(embed_text(text))
        sqlite_insert_cols: list[str] = []
        sqlite_insert_values: list[Any] = []
        if "manager_id" in columns:
            sqlite_insert_cols.append("manager_id")
            sqlite_insert_values.append(manager_id)
        if "kind" in columns:
            sqlite_insert_cols.append("kind")
            sqlite_insert_values.append(kind)
        if "filename" in columns:
            sqlite_insert_cols.append("filename")
            sqlite_insert_values.append(filename)
        if "sha256" in columns:
            sqlite_insert_cols.append("sha256")
            sqlite_insert_values.append(sha256)
        sqlite_insert_cols.append(text_col)
        sqlite_insert_values.append(text)
        sqlite_insert_cols.append("embedding")
        sqlite_insert_values.append(emb)
        placeholders = ",".join("?" for _ in sqlite_insert_cols)
        insert_statement = (
            f"INSERT INTO documents({', '.join(sqlite_insert_cols)}) VALUES ({placeholders})"
        )
        if "sha256" in columns:
            insert_or_ignore = "INSERT OR " + "IGNORE"
            insert_statement = (
                f"{insert_or_ignore} INTO documents({', '.join(sqlite_insert_cols)}) "
                f"VALUES ({placeholders})"
            )
        cur = conn.execute(insert_statement, sqlite_insert_values)
        if "sha256" in columns:
            existing = conn.execute(
                f"SELECT {id_col} FROM documents WHERE sha256 = ?",
                (sha256,),
            ).fetchone()
            if existing is None:
                raise RuntimeError("Failed to insert or resolve existing document")
            doc_id = int(existing[0])
        else:
            doc_id = int(cur.lastrowid)
        has_associations = bool(_sqlite_columns(conn, "document_managers"))
        conn.execute(
            f"CREATE TABLE IF NOT EXISTS document_managers ("
            f"doc_id INTEGER NOT NULL REFERENCES documents({id_col}) ON DELETE CASCADE, "
            "manager_id INTEGER NOT NULL, PRIMARY KEY (doc_id, manager_id))"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_document_managers_manager "
            "ON document_managers (manager_id, doc_id)"
        )
        if not has_associations and "manager_id" in columns:
            conn.execute(
                f"INSERT INTO document_managers (doc_id, manager_id) "
                f"SELECT {id_col}, manager_id FROM documents WHERE manager_id IS NOT NULL "
                "ON CONFLICT (doc_id, manager_id) DO NOTHING"
            )
    if manager_id is not None:
        marker = "%s" if is_pg else "?"
        conn.execute(
            f"INSERT INTO document_managers (doc_id, manager_id) VALUES ({marker}, {marker}) "
            "ON CONFLICT (doc_id, manager_id) DO NOTHING",
            (doc_id, manager_id),
        )
    return doc_id


def _normalize_manager_filter(
    manager_id: int | None = None,
    manager_ids: Collection[int] | None = None,
) -> list[int]:
    """Normalize single/multi manager filters into a deduplicated list of IDs."""
    selected: list[int] = []
    if manager_id is not None and not isinstance(manager_id, bool):
        selected.append(int(manager_id))
    if manager_ids is not None:
        for raw_id in manager_ids:
            if isinstance(raw_id, bool):
                continue
            value = int(raw_id)
            if value not in selected:
                selected.append(value)
    return selected


def search_documents(
    query: str,
    db_path: str | None = None,
    k: int = 3,
    manager_id: int | None = None,
    *,
    manager_ids: Collection[int] | None = None,
    connection: Any | None = None,
) -> list[dict[str, Any]]:
    """Return top ``k`` docs similar to ``query``, optionally filtered by manager(s)."""
    if k <= 0:
        return []
    selected_manager_ids = _normalize_manager_filter(manager_id=manager_id, manager_ids=manager_ids)
    owns_connection = connection is None
    conn = connection if connection is not None else connect_db(db_path)
    try:
        is_pg = _is_postgres_connection(conn)
        if is_pg:
            if register_vector:
                register_vector(conn)
                qvec = Vector(_pgvector_embedding(query))
            else:
                qvec = _pgvector_embedding(query)
            where_clause = ""
            manager_name_expr = "m.name"
            params: list[Any] = [qvec]
            if len(selected_manager_ids) == 1:
                where_clause = (
                    "WHERE EXISTS (SELECT 1 FROM document_managers dm "
                    "WHERE dm.doc_id = d.doc_id AND dm.manager_id = %s)"
                )
                params.append(selected_manager_ids[0])
            elif len(selected_manager_ids) > 1:
                placeholders = ", ".join("%s" for _ in selected_manager_ids)
                manager_name_expr = (
                    "(SELECT string_agg(am.name, ', ' ORDER BY am.manager_id) "
                    "FROM document_managers dm "
                    "JOIN managers am ON am.manager_id = dm.manager_id "
                    f"WHERE dm.doc_id = d.doc_id AND dm.manager_id IN ({placeholders}))"
                )
                where_clause = (
                    "WHERE EXISTS (SELECT 1 FROM document_managers dm "
                    f"WHERE dm.doc_id = d.doc_id AND dm.manager_id IN ({placeholders}))"
                )
                params = [*selected_manager_ids, qvec, *selected_manager_ids]
            elif _postgres_columns(conn, "document_managers"):
                # Unfiltered document search represents every explicit association,
                # not only the compatibility owner retained on documents.manager_id.
                manager_name_expr = (
                    "(SELECT string_agg(am.name, ', ' ORDER BY am.manager_id) "
                    "FROM document_managers dm "
                    "JOIN managers am ON am.manager_id = dm.manager_id "
                    "WHERE dm.doc_id = d.doc_id)"
                )
            params.append(k)
            rows = conn.execute(
                (
                    "SELECT d.doc_id, d.text, d.kind, d.filename, "
                    f"{manager_name_expr}, d.embedding <=> %s::vector AS dist "
                    "FROM documents d LEFT JOIN managers m ON d.manager_id = m.manager_id "
                    f"{where_clause} "
                    "ORDER BY dist LIMIT %s"
                ),
                tuple(params),
            ).fetchall()
            return [
                {
                    "doc_id": doc_id,
                    "content": content,
                    "kind": kind,
                    "filename": filename,
                    "manager_name": manager_name,
                    "distance": dist,
                }
                for doc_id, content, kind, filename, manager_name, dist in rows
            ]
        # Process documents one at a time to avoid loading entire dataset into memory
        # Use a heap to keep only top k results, bounding memory to O(k) instead of O(n)
        columns = _sqlite_columns(conn, "documents")
        if not columns:
            return []
        id_col = "doc_id" if "doc_id" in columns else "id"
        text_col = "text" if "text" in columns else "content"
        has_manager_id = "manager_id" in columns
        manager_pk_col = None
        manager_columns: set[str] = set()
        has_associations = bool(_sqlite_columns(conn, "document_managers"))
        if has_manager_id or (has_associations and bool(selected_manager_ids)):
            manager_columns = _sqlite_columns(conn, "managers")
            if "manager_id" in manager_columns:
                manager_pk_col = "manager_id"
            elif "id" in manager_columns:
                manager_pk_col = "id"
        if selected_manager_ids and not (has_manager_id or has_associations):
            return []
        where_clause = ""
        sqlite_params: list[Any] = []
        if len(selected_manager_ids) == 1:
            where_clause = (
                f"WHERE EXISTS (SELECT 1 FROM document_managers dm "
                f"WHERE dm.doc_id = d.{id_col} AND dm.manager_id = ?)"
                if has_associations
                else "WHERE d.manager_id = ?"
            )
            sqlite_params.append(selected_manager_ids[0])
        elif len(selected_manager_ids) > 1:
            placeholders = ",".join("?" for _ in selected_manager_ids)
            where_clause = (
                f"WHERE EXISTS (SELECT 1 FROM document_managers dm "
                f"WHERE dm.doc_id = d.{id_col} AND dm.manager_id IN ({placeholders}))"
                if has_associations
                else f"WHERE d.manager_id IN ({placeholders})"
            )
            sqlite_params.extend(selected_manager_ids)
        kind_expr = "COALESCE(d.kind, 'note')" if "kind" in columns else "'note'"
        filename_expr = "d.filename" if "filename" in columns else "NULL"
        resolve_multi_assoc_names = (
            len(selected_manager_ids) > 1
            and has_associations
            and manager_pk_col is not None
            and "name" in manager_columns
        )
        if resolve_multi_assoc_names:
            manager_name_expr = "NULL"
            join_clause = ""
        else:
            manager_name_expr = "m.name" if manager_pk_col and "name" in manager_columns else "NULL"
            if len(selected_manager_ids) == 1:
                manager_join = str(int(selected_manager_ids[0]))
                join_clause = (
                    f"LEFT JOIN managers m ON {manager_join} = m.{manager_pk_col}"
                    if manager_pk_col
                    else ""
                )
            else:
                join_clause = (
                    f"LEFT JOIN managers m ON d.manager_id = m.{manager_pk_col}"
                    if manager_pk_col and has_manager_id
                    else ""
                )
        cur = conn.execute(
            (
                f"SELECT d.{id_col}, d.{text_col}, "
                f"{kind_expr}, {filename_expr}, "
                f"{manager_name_expr}, d.embedding "
                f"FROM documents d {join_clause} {where_clause}"
            ),
            tuple(sqlite_params),
        )
        qvec = embed_text(query)
        # Use a max heap (negate distances for heapq which is a min heap)
        heap: list[tuple[float, int, dict[str, Any]]] = []
        for doc_id, content, kind, filename, manager_name, emb_json in cur:
            if not emb_json:
                continue
            emb = json.loads(emb_json)
            dist = math.sqrt(sum((a - b) ** 2 for a, b in zip(qvec, emb, strict=False)))
            result = {
                "doc_id": doc_id,
                "content": content,
                "kind": kind,
                "filename": filename,
                "manager_name": manager_name,
                "distance": dist,
            }
            # Break equal-distance ties by ID, never by comparing result dictionaries.
            # Negating both keys keeps the worst retained document at the root.
            entry = (-dist, -int(doc_id), result)
            if len(heap) < k:
                heapq.heappush(heap, entry)
            elif entry[:2] > heap[0][:2]:
                heapq.heapreplace(heap, entry)
        # Extract results and sort by distance (ascending)
        results = [item[2] for item in heap]
        results.sort(key=lambda r: (r["distance"], r["doc_id"]))
        if resolve_multi_assoc_names and results:
            doc_ids = [r["doc_id"] for r in results]
            doc_placeholders = ",".join("?" for _ in doc_ids)
            mgr_placeholders = ",".join("?" for _ in selected_manager_ids)
            assoc_sql = (
                "SELECT dm.doc_id, m.name "
                "FROM document_managers dm "
                f"JOIN managers m ON m.{manager_pk_col} = dm.manager_id "
                f"WHERE dm.doc_id IN ({doc_placeholders}) "
                f"AND dm.manager_id IN ({mgr_placeholders}) "
                "ORDER BY dm.doc_id, dm.manager_id"
            )
            assoc_rows = conn.execute(
                assoc_sql, tuple(doc_ids) + tuple(selected_manager_ids)
            ).fetchall()
            names_by_doc: dict[Any, list[str]] = {}
            for assoc_doc_id, assoc_manager_name in assoc_rows:
                if assoc_manager_name is not None:
                    names_by_doc.setdefault(assoc_doc_id, []).append(str(assoc_manager_name))
            for result in results:
                names = names_by_doc.get(result["doc_id"])
                result["manager_name"] = ", ".join(names) if names else None
        return results
    finally:
        if owns_connection:
            conn.close()
