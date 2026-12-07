"""Disk-backed, scan-keyed lookups for the document export."""

import os
import tempfile
from contextlib import contextmanager

import duckdb

from export import _format_translation_timestamp


@contextmanager
def document_lookup(links_path, translations_path):
    with tempfile.TemporaryDirectory(prefix="document-lookup-") as directory:
        conn = duckdb.connect(os.path.join(directory, "lookup.duckdb"))
        try:
            conn.execute("SET memory_limit = '2GB'")
            conn.execute("SET threads = 2")
            if os.path.isfile(links_path):
                print("Preparing disk-backed linked entity lookup...")
                conn.execute(
                    """
                    CREATE TABLE links AS
                    SELECT split_part(split_part(annotation_id, '#', 1),
                                      'annotations:entities:', 2) AS filename,
                           entity_uri, entity_type, entity_label, annotation_id
                    FROM read_parquet(?)
                    WHERE entity_uri IS NOT NULL AND entity_uri LIKE 'http%'
                    ORDER BY 1, annotation_id
                    """,
                    [links_path],
                )
            else:
                conn.execute(
                    "CREATE TABLE links (filename VARCHAR, entity_uri VARCHAR, "
                    "entity_type VARCHAR, entity_label VARCHAR, annotation_id VARCHAR)"
                )
            if translations_path and os.path.isfile(translations_path):
                print("Preparing disk-backed translation lookup...")
                columns = {
                    row[0]
                    for row in conn.execute(
                        "DESCRIBE SELECT * FROM read_parquet(?)", [translations_path]
                    ).fetchall()
                }
                model = "model::VARCHAR" if "model" in columns else "NULL::VARCHAR"
                generated = (
                    "generated_at::VARCHAR"
                    if "generated_at" in columns
                    else "NULL::VARCHAR"
                )
                conn.execute(
                    f"""
                    CREATE TABLE translations AS
                    SELECT trim(filename) AS filename, filename AS original_filename,
                           trim(translation) AS translation,
                           {model} AS model, {generated} AS generated_at
                    FROM read_parquet(?)
                    WHERE filename IS NOT NULL AND translation IS NOT NULL
                      AND trim(translation) != ''
                    ORDER BY original_filename
                    """,
                    [translations_path],
                )
            else:
                conn.execute(
                    "CREATE TABLE translations (filename VARCHAR, original_filename VARCHAR, "
                    "translation VARCHAR, model VARCHAR, generated_at VARCHAR)"
                )
            yield conn
        finally:
            conn.close()


def scan_data(conn, filenames):
    if not filenames:
        return {}, {}
    filenames = sorted(filenames)
    parameters = [filenames[0], filenames[-1], filenames]
    entities = {}
    for filename, uri, kind, label, annotation in conn.execute(
        "SELECT filename, entity_uri, entity_type, entity_label, annotation_id "
        "FROM links WHERE filename BETWEEN ? AND ? AND filename IN "
        "(SELECT unnest(?::VARCHAR[])) ORDER BY annotation_id",
        parameters,
    ).fetchall():
        entities.setdefault(filename, []).append(
            {
                "entity_uri": uri,
                "entity_type": kind or "Type",
                "entity_label": label or uri,
                "annotation_id": annotation,
            }
        )
    translations = {}
    for filename, text, model, generated_at in conn.execute(
        "SELECT filename, translation, model, generated_at FROM translations "
        "WHERE filename BETWEEN ? AND ? AND filename IN "
        "(SELECT unnest(?::VARCHAR[])) ORDER BY original_filename",
        parameters,
    ).fetchall():
        if filename:
            translations[filename] = {
                "translation": text,
                "model": model.strip() if model and model.strip() else None,
                "generated_at": _format_translation_timestamp(generated_at),
            }
    return entities, translations
