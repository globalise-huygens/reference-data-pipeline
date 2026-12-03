"""
Export top-level segmentation-model documents to CSV with identifier, inventory number, scan filenames,
title, date, settlement, method, start/end scan types, languages, and translation
(per-scan translations joined with the unit separator, ``\x1f``).

Output paths:
  Local disk: <output_dir>/document/documents.csv (default: data/output/s3/document/documents.csv)
  S3: <s3-prefix>document/documents.csv (e.g. objects/document/documents.csv)
"""

import argparse
import csv
import gzip
import itertools
import logging
import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

import duckdb

from utils import (
    add_s3_arguments,
    build_s3_upload_config,
    create_s3_client,
)

# Configure logging
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

TYPE_URI_PREFIX = "https://id.globalise.nl/hdl:20.500.14722/thesaurus:"
PLACE_URI_PREFIX = "https://id.globalise.nl/hdl:20.500.14722/place:"

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DEFAULT_TRANSLATIONS_PARQUET = os.environ.get(
    "TRANSLATIONS_PARQUET",
    os.path.join(ROOT_DIR, "data", "input", "document", "translations.parquet"),
)

# Database setup
DATABASE_URL = os.environ.get("DATABASE_URL", "sqlite:///globalise_documents.db")


def get_sqlite_path(database_url: str) -> str:
    """Extract filesystem path from a SQLite database URL.

    Args:
        database_url: SQLite database URL or plain path (e.g. 'sqlite:///path/to/db.sqlite').

    Returns:
        Filesystem path to the SQLite database.

    Examples:
        >>> get_sqlite_path("sqlite:////home/user/test.db")
        '/home/user/test.db'
        >>> get_sqlite_path("sqlite:///relative/test.db")
        'relative/test.db'
        >>> get_sqlite_path("/home/user/test.db")
        '/home/user/test.db'
        >>> get_sqlite_path("sqlite:////home/user/test.db?mode=ro")
        '/home/user/test.db'
    """
    url = database_url.split("?")[0]
    if url.startswith("sqlite:///"):
        return url[len("sqlite:///") :]
    if url.startswith("sqlite://"):
        return url[len("sqlite://") :]
    return url


def get_settlement(document):
    """Get the settlement identifier URI and label for a document.

    Examples:
        >>> get_settlement(None)
        ('', '')
        >>> from types import SimpleNamespace
        >>> loc = SimpleNamespace(id="uuid-1", glob_id="GLOB2_1848", labels=[SimpleNamespace(label="Batavia")])
        >>> doc = SimpleNamespace(location=loc)
        >>> get_settlement(doc)
        ('https://id.globalise.nl/hdl:20.500.14722/place:GLOB2_1848', 'Batavia')
    """
    loc = getattr(document, "location", None)
    if loc:
        glob_id = getattr(loc, "glob_id", None)
        settlement_id = (
            f"{PLACE_URI_PREFIX}{glob_id.strip()}"
            if glob_id and glob_id.strip()
            else ""
        )
        labels = getattr(loc, "labels", None)
        if labels and labels[0] and getattr(labels[0], "label", None):
            settlement_label = labels[0].label
        else:
            settlement_label = getattr(loc, "glob_id", "") or ""
        return settlement_id, settlement_label
    return "", ""


def get_inventory_number(document):
    """Get the inventory number for a document.

    Examples:
        >>> get_inventory_number(None)
        ''
    """
    inv = getattr(document, "inventory", None)
    if inv:
        return getattr(inv, "inventory_number", "") or ""
    return ""


def get_start_end_scan_filenames(document):
    """Get the first and last scan filenames for a document, sorted by scan name.

    Examples:
        >>> get_start_end_scan_filenames(None)
        ('', '')
    """
    pages = getattr(document, "pages", None)
    if not pages:
        return "", ""

    sorted_pages = sorted(
        pages,
        key=lambda p: (
            p.page.scan.filename
            if (
                p
                and getattr(p, "page", None)
                and getattr(p.page, "scan", None)
                and getattr(p.page.scan, "filename", None)
            )
            else ""
        ),
    )
    first_page_link = sorted_pages[0] if sorted_pages else None
    last_page_link = sorted_pages[-1] if sorted_pages else None

    start_scan_filename = ""
    end_scan_filename = ""

    if (
        first_page_link
        and getattr(first_page_link, "page", None)
        and getattr(first_page_link.page, "scan", None)
        and getattr(first_page_link.page.scan, "filename", None)
    ):
        start_scan_filename = first_page_link.page.scan.filename or ""

    if (
        last_page_link
        and getattr(last_page_link, "page", None)
        and getattr(last_page_link.page, "scan", None)
        and getattr(last_page_link.page.scan, "filename", None)
    ):
        end_scan_filename = last_page_link.page.scan.filename or ""

    return start_scan_filename, end_scan_filename


def get_ordered_page_links(document):
    """Get document page links sorted by scan filename.

    Examples:
        >>> get_ordered_page_links(None)
        []
    """
    pages = getattr(document, "pages", None)
    if not pages:
        return []

    return sorted(
        pages,
        key=lambda p: (
            p.page.scan.filename
            if (
                p
                and getattr(p, "page", None)
                and getattr(p.page, "scan", None)
                and getattr(p.page.scan, "filename", None)
            )
            else ""
        ),
    )


def get_start_end_page_links(document):
    """Get the first and last page links for a document, sorted by scan filename.

    Examples:
        >>> get_start_end_page_links(None)
        (None, None)
    """
    sorted_pages = get_ordered_page_links(document)
    if not sorted_pages:
        return None, None

    return sorted_pages[0], sorted_pages[-1]


def get_start_end_scan_types(document):
    """Get the scan types of the first and last scans for a document.

    Examples:
        >>> get_start_end_scan_types(None)
        ('', '')
    """
    first_page_link, last_page_link = get_start_end_page_links(document)
    if not first_page_link or not last_page_link:
        return "", ""

    start_scan_type = ""
    end_scan_type = ""

    if (
        first_page_link
        and getattr(first_page_link, "page", None)
        and getattr(first_page_link.page, "scan", None)
    ):
        scan_type = getattr(first_page_link.page.scan, "scan_type", None)
        if scan_type:
            start_scan_type = (
                scan_type.value if hasattr(scan_type, "value") else str(scan_type)
            )

    if (
        last_page_link
        and getattr(last_page_link, "page", None)
        and getattr(last_page_link.page, "scan", None)
    ):
        scan_type = getattr(last_page_link.page.scan, "scan_type", None)
        if scan_type:
            end_scan_type = (
                scan_type.value if hasattr(scan_type, "value") else str(scan_type)
            )

    return start_scan_type, end_scan_type


def get_date_start(document):
    """Get the document's earliest begin date in ISO 8601 format.

    Examples:
        >>> from types import SimpleNamespace
        >>> get_date_start(SimpleNamespace(date_earliest_begin=None))
        ''
    """
    if document.date_earliest_begin:
        return document.date_earliest_begin.isoformat()
    return ""


def get_date_latest_begin(document):
    """Get the document's latest begin date in ISO 8601 format.

    Examples:
        >>> from types import SimpleNamespace
        >>> get_date_latest_begin(SimpleNamespace(date_latest_begin=None))
        ''
    """
    if document.date_latest_begin:
        return document.date_latest_begin.isoformat()
    return ""


def get_date_earliest_end(document):
    """Get the document's earliest end date in ISO 8601 format.

    Examples:
        >>> from types import SimpleNamespace
        >>> get_date_earliest_end(SimpleNamespace(date_earliest_end=None))
        ''
    """
    if document.date_earliest_end:
        return document.date_earliest_end.isoformat()
    return ""


def get_date_end(document):
    """Get the document's latest end date in ISO 8601 format.

    Examples:
        >>> from types import SimpleNamespace
        >>> get_date_end(SimpleNamespace(date_latest_end=None))
        ''
    """
    if document.date_latest_end:
        return document.date_latest_end.isoformat()
    return ""


def get_identification_method(document):
    """Get the identification method name.

    Examples:
        >>> get_identification_method(None)
        ''
    """
    method = getattr(document, "method", None)
    if method:
        return getattr(method, "name", "") or ""
    return ""


def get_document_type_uuids(document):
    """Get a comma-separated list of linked document type UUIDs.

    Examples:
        >>> get_document_type_uuids(None)
        ''
    """
    types_linked = getattr(document, "document_types_linked", None)
    if not types_linked:
        return ""

    type_ids = sorted(
        f"{TYPE_URI_PREFIX}{link.document_type.id}"
        for link in types_linked
        if link
        and getattr(link, "document_type", None)
        and getattr(link.document_type, "id", None)
    )
    return ",".join(type_ids)


def get_languages(document):
    """Get a comma-separated list of distinct language codes for a document sorted alphabetically.

    Examples:
        >>> get_languages(None)
        ''
        >>> from types import SimpleNamespace
        >>> scan1 = SimpleNamespace(languages="nld,fra")
        >>> scan2 = SimpleNamespace(languages="unknown,nld,deu")
        >>> p1 = SimpleNamespace(page=SimpleNamespace(scan=scan1))
        >>> p2 = SimpleNamespace(page=SimpleNamespace(scan=scan2))
        >>> doc = SimpleNamespace(pages=[p1, p2])
        >>> get_languages(doc)
        'deu,fra,nld'
    """
    if not document:
        return ""

    codes = set()

    def collect(doc):
        for link in getattr(doc, "pages", None) or []:
            pg = getattr(link, "page", None) if link else None
            scan = getattr(pg, "scan", None) if pg else getattr(link, "scan", None)
            raw = getattr(scan, "languages", None) if scan else None
            if raw:
                for code in raw.split(","):
                    code = code.strip().lower()
                    if code and code != "unknown":
                        codes.add(code)
        for subdoc in getattr(doc, "sub_documents", None) or []:
            collect(subdoc)

    collect(document)
    return ",".join(sorted(codes))


def export_documents_csv(
    output_dir: str,
    gzipped: bool = True,
    s3_client=None,
    s3_config=None,
    database_url: str = DATABASE_URL,
    translations_parquet: str = DEFAULT_TRANSLATIONS_PARQUET,
):
    """Export segmentation-model root documents to CSV, locally or to S3.

    Uses DuckDB with a 6 GB memory limit and one thread, spilling to temporary
    disk space as needed. Translations are written one document at a time.
    Temporary disk space is also required for the output file; set TMPDIR to
    use another location. Settlement labels and URIs are comma-separated in
    matching order, with the primary settlement first.

    Args:
        output_dir: Base local output directory (or S3 key prefix root).
        gzipped: When True, gzip-compress the output file.
        s3_client: Initialized Boto3 S3 client, or None to write to disk.
        s3_config: S3UploadConfig instance, or None to write to disk.
        database_url: Connection URL or filesystem path to the SQLite database.
        translations_parquet: Parquet file with ``filename`` and ``translation``
            columns. The translations of a document's scans are joined with
            the unit separator (``\x1f``) in scan filename order into the
            ``translation`` column. Every distinct scan from the document's
            lowest to highest scan filename (within the same filename prefix)
            contributes one entry, including scans not linked to the document;
            scans without a translation contribute an empty string.
            When the file does not exist, all scan entries are empty.

    Examples:
        >>> import sqlite3
        >>> with tempfile.TemporaryDirectory() as tmp_dir:
        ...     db_file = os.path.join(tmp_dir, "test.db")
        ...     conn = sqlite3.connect(db_file)
        ...     _ = conn.execute("CREATE TABLE document (id TEXT PRIMARY KEY, inventory_id TEXT, title TEXT, date_earliest_begin DATE, date_latest_begin DATE, date_earliest_end DATE, date_latest_end DATE, location_id TEXT, method_id TEXT, part_of_id TEXT)")
        ...     _ = conn.execute("CREATE TABLE inventory (id TEXT PRIMARY KEY, inventory_number TEXT)")
        ...     _ = conn.execute("CREATE TABLE document2documenttype (document_id TEXT, document_type_id TEXT)")
        ...     _ = conn.execute("CREATE TABLE document_type (id TEXT PRIMARY KEY)")
        ...     _ = conn.execute("CREATE TABLE page2document (document_id TEXT, page_id TEXT)")
        ...     _ = conn.execute("CREATE TABLE page (id TEXT PRIMARY KEY, scan_id TEXT)")
        ...     _ = conn.execute("CREATE TABLE scan (id TEXT PRIMARY KEY, filename TEXT, scan_type TEXT, languages TEXT)")
        ...     _ = conn.execute("CREATE TABLE settlement (id TEXT PRIMARY KEY, glob_id TEXT)")
        ...     _ = conn.execute("CREATE TABLE settlement_label (id TEXT, settlement_id TEXT, label TEXT)")
        ...     _ = conn.execute("CREATE TABLE document_settlement (document_id TEXT, settlement_id TEXT)")
        ...     _ = conn.execute("CREATE TABLE document_identification_method (id TEXT PRIMARY KEY, name TEXT)")
        ...     _ = conn.execute("INSERT INTO document VALUES ('doc-1', 'inv-1', 'Test Title', '1650-01-01', '1650-01-01', '1650-01-02', '1650-01-02', 'loc-1', 'meth-1', NULL)")
        ...     _ = conn.execute("INSERT INTO document VALUES ('doc-2', 'inv-1', 'Doc with Scans', '1650-01-01', '1650-01-01', '1650-01-02', '1650-01-02', 'loc-1', 'meth-1', NULL)")
        ...     _ = conn.execute("INSERT INTO document VALUES ('doc-3', 'inv-1', 'Linked only', NULL, NULL, NULL, NULL, NULL, 'meth-1', NULL)")
        ...     _ = conn.execute("INSERT INTO document VALUES ('doc-4', 'inv-1', 'No settlement', NULL, NULL, NULL, NULL, NULL, 'meth-1', NULL)")
        ...     _ = conn.execute("INSERT INTO document VALUES ('child', 'inv-1', 'Child', NULL, NULL, NULL, NULL, NULL, 'meth-1', 'doc-1')")
        ...     _ = conn.execute("INSERT INTO document VALUES ('manual', 'inv-1', 'Manual', NULL, NULL, NULL, NULL, NULL, 'meth-2', NULL)")
        ...     _ = conn.execute("INSERT INTO scan VALUES ('scan-1', 'NL-HaNA_1.04.02_4088_0329', 'Text', 'nld')")
        ...     _ = conn.execute("INSERT INTO scan VALUES ('scan-2', 'NL-HaNA_1.04.02_4088_0330', 'Text', 'fra,nld')")
        ...     _ = conn.execute("INSERT INTO document VALUES ('doc-5', 'inv-1', 'Gap', NULL, NULL, NULL, NULL, NULL, 'meth-1', NULL)")
        ...     _ = conn.execute("INSERT INTO scan VALUES ('scan-5', 'NL-HaNA_1.04.02_4088_0340', 'Text', 'nld')")
        ...     _ = conn.execute("INSERT INTO scan VALUES ('scan-6', 'NL-HaNA_1.04.02_4088_0341', 'Text', 'nld')")
        ...     _ = conn.execute("INSERT INTO scan VALUES ('scan-7', 'NL-HaNA_1.04.02_4088_0342', 'Text', 'nld')")
        ...     _ = conn.execute("INSERT INTO page VALUES ('page-5', 'scan-5')")
        ...     _ = conn.execute("INSERT INTO page VALUES ('page-7', 'scan-7')")
        ...     _ = conn.execute("INSERT INTO page2document VALUES ('doc-5', 'page-5'), ('doc-5', 'page-7')")
        ...     _ = conn.execute("INSERT INTO page VALUES ('page-1', 'scan-1')")
        ...     _ = conn.execute("INSERT INTO page VALUES ('page-2', 'scan-2')")
        ...     _ = conn.execute("INSERT INTO page VALUES ('page-3', 'scan-1')")
        ...     _ = conn.execute("INSERT INTO page2document VALUES ('doc-2', 'page-1')")
        ...     _ = conn.execute("INSERT INTO page2document VALUES ('doc-2', 'page-2')")
        ...     _ = conn.execute("INSERT INTO page2document VALUES ('doc-2', 'page-3')")
        ...     _ = conn.execute("INSERT INTO inventory VALUES ('inv-1', '1234')")
        ...     _ = conn.execute("INSERT INTO settlement VALUES ('loc-1', 'GLOB_1')")
        ...     _ = conn.execute("INSERT INTO settlement VALUES ('loc-2', 'GLOB_2')")
        ...     _ = conn.execute("INSERT INTO settlement VALUES ('loc-3', 'GLOB_3')")
        ...     _ = conn.execute("INSERT INTO settlement_label VALUES ('lbl-1', 'loc-1', 'Batavia')")
        ...     _ = conn.execute("INSERT INTO settlement_label VALUES ('lbl-2', 'loc-2', 'Bantam')")
        ...     _ = conn.execute("INSERT INTO settlement_label VALUES ('lbl-3', 'loc-2', 'Alternative name')")
        ...     _ = conn.execute("INSERT INTO document_settlement VALUES ('doc-2', 'loc-1'), ('doc-2', 'loc-2'), ('doc-2', 'loc-3'), ('doc-3', 'loc-2'), ('child', 'loc-2')")
        ...     _ = conn.execute("INSERT INTO document_identification_method VALUES ('meth-1', 'Segmentation model')")
        ...     _ = conn.execute("INSERT INTO document_identification_method VALUES ('meth-2', 'Manual')")
        ...     conn.commit()
        ...     conn.close()
        ...     out_dir = os.path.join(tmp_dir, "out")
        ...     missing = os.path.join(tmp_dir, "missing.parquet")
        ...     export_documents_csv(out_dir, gzipped=False, database_url=db_file, translations_parquet=missing)
        ...     import csv
        ...     with open(os.path.join(out_dir, "document", "documents.csv"), newline="") as f:
        ...         rows = list(csv.DictReader(f))
        ...     print(",".join(rows[0]))
        ...     print(rows[0]["identifier"], repr(rows[0]["translation"]))
        ...     print(rows[1]["identifier"], repr(rows[1]["translation"]))
        ...     print(len(rows))
        ...     print(rows[2]["settlement"], rows[2]["settlement_id"])
        ...     print(repr(rows[3]["settlement"]), repr(rows[3]["settlement_id"]))
        ...     tr = os.path.join(tmp_dir, "translations.parquet")
        ...     _ = duckdb.execute(f"COPY (SELECT 'NL-HaNA_1.04.02_4088_0330' AS filename, 'second' AS translation UNION ALL SELECT 'NL-HaNA_1.04.02_4088_0329', 'first') TO '{tr}' (FORMAT PARQUET)")
        ...     export_documents_csv(out_dir, gzipped=False, database_url=db_file, translations_parquet=tr)
        ...     with open(os.path.join(out_dir, "document", "documents.csv"), newline="") as f:
        ...         print(repr(list(csv.DictReader(f))[1]["translation"]))
        ...     _ = duckdb.execute(f"COPY (SELECT 'NL-HaNA_1.04.02_4088_0329' AS filename, 'same' AS translation UNION ALL SELECT 'NL-HaNA_1.04.02_4088_0330', 'same') TO '{tr}' (FORMAT PARQUET, OVERWRITE true)")
        ...     export_documents_csv(out_dir, gzipped=False, database_url=db_file, translations_parquet=tr)
        ...     with open(os.path.join(out_dir, "document", "documents.csv"), newline="") as f:
        ...         print(repr(list(csv.DictReader(f))[1]["translation"]))
        ...     _ = duckdb.execute(f"COPY (SELECT 'NL-HaNA_1.04.02_4088_0340' AS filename, 'a' AS translation UNION ALL SELECT 'NL-HaNA_1.04.02_4088_0341', 'b' UNION ALL SELECT 'NL-HaNA_1.04.02_4088_0342', 'c') TO '{tr}' (FORMAT PARQUET, OVERWRITE true)")
        ...     export_documents_csv(out_dir, gzipped=False, database_url=db_file, translations_parquet=tr)
        ...     with open(os.path.join(out_dir, "document", "documents.csv"), newline="") as f:
        ...         print(repr(list(csv.DictReader(f))[4]["translation"]))
        ...     tr_partial = os.path.join(tmp_dir, "partial.parquet")
        ...     _ = duckdb.execute(f"COPY (SELECT 'NL-HaNA_1.04.02_4088_0330' AS filename, 'second' || chr(13) || 'part' AS translation) TO '{tr_partial}' (FORMAT PARQUET)")
        ...     export_documents_csv(out_dir, gzipped=False, database_url=db_file, translations_parquet=tr_partial)
        ...     with open(os.path.join(out_dir, "document", "documents.csv"), newline="") as f:
        ...         print(repr(list(csv.DictReader(f))[1]["translation"]))
        ...     _ = duckdb.execute(f"COPY (SELECT 'NL-HaNA_1.04.02_4088_0329' AS filename, 'first' AS translation) TO '{tr_partial}' (FORMAT PARQUET, OVERWRITE true)")
        ...     export_documents_csv(out_dir, gzipped=True, database_url=db_file, translations_parquet=tr_partial)
        ...     with gzip.open(os.path.join(out_dir, "document", "documents.csv"), "rt", newline="") as f:
        ...         print(repr(list(csv.DictReader(f))[1]["translation"]))
        ...     out_doc_dir = os.path.join(tmp_dir, "out_doc", "document")
        ...     export_documents_csv(out_doc_dir, gzipped=False, database_url=db_file, translations_parquet=missing)
        ...     print(os.path.exists(os.path.join(out_doc_dir, "documents.csv")))
        ...     from types import SimpleNamespace
        ...     uploaded = {}
        ...     mock_s3 = SimpleNamespace(upload_file=lambda filename, bucket, key, ExtraArgs: uploaded.update(Key=key, Bucket=bucket, ExtraArgs=ExtraArgs, Content=open(filename, "rb").read()))
        ...     mock_cfg = SimpleNamespace(bucket="test-bucket", prefix="objects/", acl="public-read")
        ...     export_documents_csv(out_dir, gzipped=True, s3_client=mock_s3, s3_config=mock_cfg, database_url=db_file, translations_parquet=tr_partial)
        ...     print(uploaded["Key"], uploaded["Bucket"], uploaded["ExtraArgs"])
        ...     print("first" in gzip.decompress(uploaded["Content"]).decode())
        identifier,inventory_number,type_uuids,start_scan_filename,end_scan_filename,start_scan_type,end_scan_type,title,date_earliest_begin,date_latest_begin,date_earliest_end,date_latest_end,settlement,settlement_id,method,languages,translation
        doc-1 ''
        NL-HaNA_1.04.02_4088_0329-0330 '\\x1f'
        5
        Bantam https://id.globalise.nl/hdl:20.500.14722/place:GLOB_2
        '' ''
        'first\\x1fsecond'
        'same\\x1fsame'
        'a\\x1fb\\x1fc'
        '\\x1fsecond\\rpart'
        'first\\x1f'
        True
        objects/document/documents.csv test-bucket {'ContentType': 'text/csv; charset=utf-8', 'ContentEncoding': 'gzip', 'ACL': 'public-read'}
        True
    """
    db_path = get_sqlite_path(database_url)
    if not os.path.exists(db_path):
        raise FileNotFoundError(f"Database file not found: {db_path}")

    logger.info(f"Exporting documents CSV from {db_path} using DuckDB...")
    con = duckdb.connect()
    try:
        con.execute(
            "SET memory_limit = '6GB'; SET threads = 1; "
            "SET preserve_insertion_order = false;"
        )
        con.execute("INSTALL sqlite; LOAD sqlite;")
        escaped_db_path = db_path.replace("'", "''")
        con.execute(f"ATTACH '{escaped_db_path}' AS db (TYPE SQLITE, READ_ONLY);")
        con.execute("USE db;")

        with tempfile.TemporaryDirectory() as tmpdir:
            temp_output = os.path.join(
                tmpdir, "documents.csv.gz" if gzipped else "documents.csv"
            )
            con.execute("SET temp_directory = ?", [os.path.join(tmpdir, "duckdb")])

            if translations_parquet and os.path.isfile(translations_parquet):
                escaped_parquet = translations_parquet.replace("'", "''")
                translations_source = f"SELECT filename, translation FROM read_parquet('{escaped_parquet}')"
            else:
                logger.warning(
                    f"Translations parquet not found: {translations_parquet}; "
                    "translation column will be empty"
                )
                translations_source = "SELECT NULL::VARCHAR AS filename, NULL::VARCHAR AS translation WHERE false"

            query = f"""
                WITH translations AS (
                    {translations_source}
                ),
                scan_files AS (
                    SELECT
                        filename,
                        regexp_replace(filename, '[0-9A-Za-z]+$', '') AS prefix,
                        min(id) AS id
                    FROM scan
                    WHERE filename IS NOT NULL
                    GROUP BY filename
                ),
                doc_scans AS (
                    SELECT
                        p2d.document_id,
                        arg_min(s.filename, s.filename) AS start_scan_filename,
                        arg_max(s.filename, s.filename) AS end_scan_filename,
                        arg_min(COALESCE(s.scan_type, ''), s.filename) AS start_scan_type,
                        arg_max(COALESCE(s.scan_type, ''), s.filename) AS end_scan_type
                    FROM page2document p2d
                    JOIN page p ON p.id = p2d.page_id
                    JOIN scan s ON s.id = p.scan_id
                    GROUP BY p2d.document_id
                ),
                doc_languages AS (
                    SELECT
                        p2d.document_id,
                        string_agg(DISTINCT lower(trim(lang)), ',' ORDER BY lower(trim(lang))) AS languages
                    FROM page2document p2d
                    JOIN page p ON p.id = p2d.page_id
                    JOIN scan s ON s.id = p.scan_id
                    CROSS JOIN unnest(string_split(COALESCE(s.languages, ''), ',')) AS t(lang)
                    WHERE trim(lang) != '' AND lower(trim(lang)) != 'unknown'
                    GROUP BY p2d.document_id
                ),
                doc_types AS (
                    SELECT
                        dtl.document_id,
                        string_agg(
                            '{TYPE_URI_PREFIX}' || dt.id,
                            ',' ORDER BY '{TYPE_URI_PREFIX}' || dt.id
                        ) AS type_uuids
                    FROM document2documenttype dtl
                    JOIN document_type dt ON dt.id = dtl.document_type_id
                    GROUP BY dtl.document_id
                ),
                settlement_info AS (
                    SELECT
                        l.id AS location_id,
                        CASE
                            WHEN l.glob_id IS NOT NULL AND trim(l.glob_id) != ''
                            THEN '{PLACE_URI_PREFIX}' || trim(l.glob_id)
                            ELSE ''
                        END AS settlement_id,
                        COALESCE(
                            FIRST_VALUE(lbl.label) OVER (PARTITION BY l.id ORDER BY lbl.rowid),
                            l.glob_id,
                            ''
                        ) AS settlement_label
                    FROM settlement l
                    LEFT JOIN settlement_label lbl ON lbl.settlement_id = l.id
                    QUALIFY ROW_NUMBER() OVER (PARTITION BY l.id ORDER BY lbl.rowid) = 1
                ),
                document_settlement_ids AS (
                    SELECT document_id, settlement_id FROM document_settlement
                    UNION
                    SELECT id AS document_id, location_id AS settlement_id
                    FROM document
                    WHERE location_id IS NOT NULL
                ),
                document_settlements AS (
                    SELECT
                        ds.document_id,
                        string_agg(
                            s.settlement_label, ',' ORDER BY
                            CASE WHEN ds.settlement_id = d.location_id THEN 0 ELSE 1 END,
                            s.settlement_id, ds.settlement_id
                        ) AS settlement_labels,
                        string_agg(
                            s.settlement_id, ',' ORDER BY
                            CASE WHEN ds.settlement_id = d.location_id THEN 0 ELSE 1 END,
                            s.settlement_id, ds.settlement_id
                        ) AS settlement_ids
                    FROM document_settlement_ids ds
                    JOIN document d ON d.id = ds.document_id
                    JOIN settlement_info s ON s.location_id = ds.settlement_id
                    GROUP BY ds.document_id
                )
                SELECT
                    d.id AS document_id,
                    CASE
                        WHEN ds.start_scan_filename IS NOT NULL AND ds.end_scan_filename IS NOT NULL
                             AND regexp_matches(ds.start_scan_filename, '_[0-9A-Za-z]+$')
                             AND regexp_matches(ds.end_scan_filename, '_[0-9A-Za-z]+$')
                        THEN regexp_replace(ds.start_scan_filename, '_[0-9A-Za-z]+$', '') || '_' || regexp_extract(ds.start_scan_filename, '([0-9A-Za-z]+)$', 1) || '-' || regexp_extract(ds.end_scan_filename, '([0-9A-Za-z]+)$', 1)
                        ELSE d.id
                    END AS identifier,
                    COALESCE(i.inventory_number, '') AS inventory_number,
                    COALESCE(dt.type_uuids, '') AS type_uuids,
                    COALESCE(ds.start_scan_filename, '') AS start_scan_filename,
                    COALESCE(ds.end_scan_filename, '') AS end_scan_filename,
                    COALESCE(ds.start_scan_type, '') AS start_scan_type,
                    COALESCE(ds.end_scan_type, '') AS end_scan_type,
                    COALESCE(d.title, '') AS title,
                    COALESCE(CAST(d.date_earliest_begin AS VARCHAR), '') AS date_earliest_begin,
                    COALESCE(CAST(d.date_latest_begin AS VARCHAR), '') AS date_latest_begin,
                    COALESCE(CAST(d.date_earliest_end AS VARCHAR), '') AS date_earliest_end,
                    COALESCE(CAST(d.date_latest_end AS VARCHAR), '') AS date_latest_end,
                    COALESCE(s.settlement_labels, '') AS settlement,
                    COALESCE(s.settlement_ids, '') AS settlement_id,
                    COALESCE(m.name, '') AS method,
                    COALESCE(dl.languages, '') AS languages,
                    scan.id AS translation_scan_id,
                    COALESCE(t.translation, '') AS translation
                FROM document d
                LEFT JOIN inventory i ON i.id = d.inventory_id
                LEFT JOIN doc_types dt ON dt.document_id = d.id
                LEFT JOIN doc_scans ds ON ds.document_id = d.id
                LEFT JOIN doc_languages dl ON dl.document_id = d.id
                LEFT JOIN document_settlements s ON s.document_id = d.id
                JOIN document_identification_method m ON m.id = d.method_id
                LEFT JOIN scan_files scan
                    ON scan.prefix = regexp_replace(ds.start_scan_filename, '[0-9A-Za-z]+$', '')
                    AND scan.filename BETWEEN ds.start_scan_filename AND ds.end_scan_filename
                LEFT JOIN translations t ON t.filename = scan.filename
                WHERE d.part_of_id IS NULL AND m.name = 'Segmentation model'
                ORDER BY d.id, scan.filename
            """
            result = con.execute(query)
            columns = [column[0] for column in result.description]
            open_output = gzip.open if gzipped else open
            with open_output(temp_output, "wt", encoding="utf-8", newline="") as f:
                writer = csv.writer(f)
                writer.writerow(columns[1:-2] + ["translation"])
                rows = iter(result.fetchone, None)
                for _, document_rows in itertools.groupby(rows, key=lambda row: row[0]):
                    first = next(document_rows)
                    translations = (
                        row[-1]
                        for row in itertools.chain((first,), document_rows)
                        if row[-2] is not None
                    )
                    writer.writerow((*first[1:-2], "\x1f".join(translations)))

            if s3_client and s3_config:
                prefix = getattr(s3_config, "prefix", "") or ""
                if prefix.rstrip("/").endswith("document"):
                    s3_relative_path = "documents.csv"
                else:
                    s3_relative_path = "document/documents.csv"

                dest = f"{prefix}{s3_relative_path}"
                extra_args = {"ContentType": "text/csv; charset=utf-8"}
                if gzipped:
                    extra_args["ContentEncoding"] = "gzip"
                if getattr(s3_config, "acl", None):
                    extra_args["ACL"] = s3_config.acl
                s3_client.upload_file(
                    temp_output, s3_config.bucket, dest, ExtraArgs=extra_args
                )
            else:
                if os.path.basename(os.path.normpath(output_dir)) == "document":
                    target_path = os.path.join(output_dir, "documents.csv")
                else:
                    target_path = os.path.join(output_dir, "document", "documents.csv")
                dirpath = os.path.dirname(target_path)
                if dirpath:
                    os.makedirs(dirpath, exist_ok=True)
                shutil.move(temp_output, target_path)
                dest = target_path

        logger.info(f"Successfully exported documents to {dest}")
    finally:
        con.close()


def parse_args():
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(description="Export documents to a CSV file.")
    parser.add_argument(
        "output_dir",
        nargs="?",
        default=os.environ.get(
            "DOCUMENTS_CSV_OUTPUT_DIR",
            os.environ.get("DOCUMENTS_OUTPUT_DIR", "data/output/s3"),
        ),
        help="Base local output directory (default: data/output/s3, or DOCUMENTS_CSV_OUTPUT_DIR env var)",
    )
    parser.add_argument(
        "--gzipped", action="store_true", help="Gzip-compress the output file"
    )
    add_s3_arguments(parser)
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    s3_config = build_s3_upload_config(args)
    s3_client = create_s3_client(s3_config) if s3_config else None
    export_documents_csv(args.output_dir, args.gzipped, s3_client, s3_config)
