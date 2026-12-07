import unittest
import tempfile
import os
import sys
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from threading import Barrier, Event, Lock
from types import SimpleNamespace
from urllib.parse import urldefrag
from unittest.mock import patch

import duckdb
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

import export_documents
import export_manifests
from document_annotations import export_document_annotations
from document_lookup import document_lookup, scan_data
from export import (
    create_document_range,
    document_identified_by_jsonld,
    document_parts_jsonld,
    document_physical_to_jsonld,
    inventory_to_manifest_jsonld,
    load_scan_translations_from_parquet,
    load_scan_entities_from_parquet,
)
from models import Base, Document, DocumentIdentificationMethod, Inventory


class ConcurrentAnnotationEmitterTests(unittest.TestCase):
    def test_writes_run_concurrently_and_are_drained(self):
        barrier = Barrier(2, timeout=5)
        written = {}
        lock = Lock()

        def emit(data, path):
            barrier.wait()
            with lock:
                written[path] = data

        with export_documents.concurrent_annotation_emitter(emit, 2) as submit:
            submit({"value": 1}, "one")
            submit({"value": 2}, "two")
        self.assertEqual(written, {"one": {"value": 1}, "two": {"value": 2}})

    def test_same_path_preserves_write_order(self):
        started = Event()
        release = Event()
        second_started = Event()
        written = []

        def emit(data, path):
            if data["value"] == 1:
                started.set()
                if not release.wait(5):
                    raise TimeoutError("first write was not released")
            else:
                second_started.set()
            written.append((path, data["value"]))

        def write_both():
            with export_documents.concurrent_annotation_emitter(emit, 2) as submit:
                submit({"value": 1}, "same")
                submit({"value": 2}, "same")

        with ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(write_both)
            try:
                self.assertTrue(started.wait(5))
                self.assertFalse(second_started.wait(0.1))
            finally:
                release.set()
            future.result(timeout=5)
        self.assertEqual(written, [("same", 1), ("same", 2)])

    def test_pending_writes_are_bounded(self):
        started = Event()
        release = Event()
        attempting_fifth = Event()
        fifth_submitted = Event()

        def emit(data, path):
            started.set()
            if not release.wait(5):
                raise TimeoutError("writes were not released")

        def produce():
            with export_documents.concurrent_annotation_emitter(emit, 2) as submit:
                for index in range(5):
                    if index == 4:
                        attempting_fifth.set()
                    submit({}, str(index))
                fifth_submitted.set()

        with ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(produce)
            try:
                self.assertTrue(started.wait(5))
                self.assertTrue(attempting_fifth.wait(5))
                self.assertFalse(fifth_submitted.wait(0.1))
            finally:
                release.set()
            future.result(timeout=5)
        self.assertTrue(fifth_submitted.is_set())

    def test_write_failures_and_invalid_worker_counts_are_reported(self):
        def fail(data, path):
            raise RuntimeError("upload failed")

        with self.assertRaisesRegex(RuntimeError, "upload failed"):
            with export_documents.concurrent_annotation_emitter(fail, 2) as submit:
                submit({}, "failed")
        with self.assertRaisesRegex(ValueError, "positive"):
            with export_documents.concurrent_annotation_emitter(fail, 0):
                pass

    def test_one_worker_writes_synchronously(self):
        written = []
        with export_documents.concurrent_annotation_emitter(
            lambda data, path: written.append(path), 1
        ) as submit:
            submit({}, "one")
            self.assertEqual(written, ["one"])

    def test_worker_configuration(self):
        with (
            patch.dict(os.environ, {"DOCUMENT_ANNOTATION_UPLOAD_WORKERS": "3"}),
            patch.object(sys, "argv", ["export_documents.py"]),
        ):
            self.assertEqual(export_documents.parse_args().annotation_upload_workers, 3)
        with (
            patch.dict(os.environ, {"DOCUMENT_ANNOTATION_UPLOAD_WORKERS": "0"}),
            patch.object(sys, "argv", ["export_documents.py"]),
            patch("sys.stderr"),
            self.assertRaises(SystemExit),
        ):
            export_documents.parse_args()
        with (
            patch.dict(os.environ, {"DOCUMENT_ANNOTATION_UPLOAD_WORKERS": "3"}),
            patch.object(
                sys, "argv", ["export_documents.py", "--annotation-upload-workers", "1"]
            ),
        ):
            self.assertEqual(export_documents.parse_args().annotation_upload_workers, 1)


class DocumentExportTests(unittest.TestCase):
    def setUp(self):
        self.output = tempfile.TemporaryDirectory()
        self.addCleanup(self.output.cleanup)
        self.engine = create_engine("sqlite://")
        Base.metadata.create_all(self.engine)
        with Session(self.engine) as session:
            segmentation = DocumentIdentificationMethod(
                id="segmentation", name="Segmentation model"
            )
            manual = DocumentIdentificationMethod(id="manual", name="Manual")
            inventory = Inventory(id="inventory", inventory_number="1053")
            empty_inventory = Inventory(id="empty", inventory_number="1054")
            root = Document(
                id="root", title="Root", inventory=inventory, method=segmentation
            )
            child = Document(
                id="child",
                title="Child",
                inventory=inventory,
                method=manual,
                part_of=root,
            )
            grandchild = Document(
                id="grandchild",
                title="Grandchild",
                inventory=inventory,
                method=manual,
                part_of=child,
            )
            other_root = Document(
                id="other", title="Other", inventory=inventory, method=manual
            )
            session.add_all([root, child, grandchild, other_root, empty_inventory])
            session.commit()

    def tearDown(self):
        self.engine.dispose()

    def test_document_stages_process_inventories_separately_and_index_all(self):
        with Session(self.engine) as session:
            inventory = session.get(Inventory, "empty")
            method = session.get(DocumentIdentificationMethod, "segmentation")
            session.add(Document(id="second", title="Second", inventory=inventory, method=method))
            session.commit()

        batches = []
        with (
            patch.object(export_documents, "create_engine", return_value=self.engine),
            patch.object(export_documents, "document_lookup", return_value=nullcontext(None)),
            patch.object(export_documents, "scan_data", return_value=({}, {})),
            patch.object(export_documents, "output_framed_json"),
            patch.object(export_documents, "export_document_records",
                         side_effect=lambda docs, *args: batches.append([doc.id for doc in docs])),
            patch.object(export_documents, "export_document_annotations"),
            patch.object(export_documents, "generate_hydra_index_pages") as index,
        ):
            export_documents.export_documents(
                self.output.name, False, object(), SimpleNamespace(bucket="test"),
                stages=("documents", "annotations", "document-index"),
            )
        self.assertEqual(batches, [["root"], ["second"]])
        self.assertEqual(
            [member["title"] for member in index.call_args.args[0]], ["Root", "Second"]
        )

    def test_annotation_checkpoint_resumes_after_upload_failure(self):
        with Session(self.engine) as session:
            inventory = session.get(Inventory, "empty")
            method = session.get(DocumentIdentificationMethod, "segmentation")
            session.add(Document(id="second", inventory=inventory, method=method))
            session.commit()

        uploads = []
        fail_second = True

        def capture(data, path, **kwargs):
            uploads.append(path)
            if fail_second and path == "second":
                raise RuntimeError("upload failed")

        def annotations(docs, emit):
            emit({}, docs[0].id)

        checkpoint = os.path.join(self.output.name, export_documents.ANNOTATION_CHECKPOINT)
        config = SimpleNamespace(bucket="test")
        with (
            patch.object(export_documents, "create_engine", return_value=self.engine),
            patch.object(export_documents, "output_framed_json", side_effect=capture),
            patch.object(export_documents, "export_document_annotations", side_effect=annotations),
            patch.object(export_documents, "generate_hydra_index_pages") as index,
        ):
            with self.assertRaisesRegex(RuntimeError, "upload failed"):
                export_documents.export_documents(
                    self.output.name, False, object(), config, 2, ("annotations",)
                )
            with open(checkpoint, encoding="utf-8") as file:
                self.assertEqual(json.load(file)["completed"], {"inventory": "1053"})

            fail_second = False
            uploads.clear()
            export_documents.export_documents(
                self.output.name, False, object(), config, 2, ("annotations", "document-index")
            )
            self.assertEqual(uploads, ["second"])
            self.assertEqual(len(index.call_args.args[0]), 2)
            self.assertFalse(os.path.exists(checkpoint))

            uploads.clear()
            export_documents.export_documents(
                self.output.name, False, object(), config, 2, ("annotations",)
            )
            self.assertEqual(uploads, ["root", "second"])

    def test_checkpoint_invalidated_when_input_or_destination_changes(self):
        parquet = os.path.join(self.output.name, "inventory.parquet")
        with open(parquet, "w", encoding="utf-8") as file:
            file.write("first")
        checkpoint_path = os.path.join(self.output.name, export_documents.ANNOTATION_CHECKPOINT)
        config = SimpleNamespace(bucket="test")
        with patch.object(export_documents, "DEFAULT_INVENTORY_PARQUET", parquet):
            identity = export_documents.annotation_checkpoint_identity(
                self.output.name, False, object(), config, True
            )
            export_documents.AnnotationCheckpoint(self.output.name, identity).mark_completed("inventory", "1053")
            with open(parquet, "a", encoding="utf-8") as file:
                file.write("changed")
            changed = export_documents.annotation_checkpoint_identity(
                self.output.name, False, object(), config, True
            )
            checkpoint = export_documents.AnnotationCheckpoint(self.output.name, changed)
            self.assertEqual(checkpoint.completed, {})
            checkpoint.mark_completed("inventory", "1053")

            other_destination = export_documents.annotation_checkpoint_identity(
                self.output.name, False, object(), SimpleNamespace(bucket="other"), True
            )
            self.assertEqual(
                export_documents.AnnotationCheckpoint(self.output.name, other_destination).completed,
                {},
            )
        self.assertTrue(os.path.exists(checkpoint_path))

    def test_checkpoint_identity_ignores_empty_sqlite_wal_but_detects_writes(self):
        database = os.path.join(self.output.name, "documents.db")
        connection = sqlite3.connect(database)
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("CREATE TABLE example (value INTEGER)")
        connection.close()

        with patch.object(export_documents, "DATABASE_URL", f"sqlite:///{database}"):
            identity = export_documents.annotation_checkpoint_identity(
                self.output.name, False, None, None, False
            )
            connection = sqlite3.connect(database)
            self.addCleanup(connection.close)
            connection.execute("SELECT * FROM example").fetchall()
            self.assertEqual(
                identity,
                export_documents.annotation_checkpoint_identity(
                    self.output.name, False, None, None, False
                ),
            )
            connection.execute("INSERT INTO example VALUES (1)")
            connection.commit()
            self.assertNotEqual(
                identity,
                export_documents.annotation_checkpoint_identity(
                    self.output.name, False, None, None, False
                ),
            )

    def test_scan_lookup_includes_inventory_gaps_and_descendants(self):
        def scan(filename):
            return SimpleNamespace(filename=filename)

        def document(inventory, pages=(), children=()):
            return SimpleNamespace(
                inventory_id=inventory.id,
                inventory=inventory,
                pages=[SimpleNamespace(page=SimpleNamespace(scan=scan(name))) for name in pages],
                sub_documents=list(children),
            )

        inventory = SimpleNamespace(id="one", scans=[scan("gap")])
        other = SimpleNamespace(id="two", scans=[scan("other-gap")])
        root = document(inventory, ["root"], [document(other, ["child"])])
        self.assertEqual(
            export_documents.document_scan_filenames([root]),
            {"gap", "root", "other-gap", "child"},
        )

    def test_disk_lookup_matches_original_scan_loaders(self):
        with tempfile.TemporaryDirectory() as directory:
            links = os.path.join(directory, "links.parquet")
            translations = os.path.join(directory, "translations.parquet")
            scan = "NL-HaNA_1.04.02_1053_0001"
            other = "NL-HaNA_1.04.02_1054_0001"
            with duckdb.connect() as conn:
                conn.execute("CREATE TABLE links (annotation_id VARCHAR, entity_uri VARCHAR, entity_type VARCHAR, entity_label VARCHAR)")
                conn.executemany(
                    "INSERT INTO links VALUES (?, ?, ?, ?)",
                    [
                        (f"prefix/annotations:entities:{scan}#1", "https://example.org/a", "Person", "A"),
                        (f"prefix/annotations:entities:{other}#2", "https://example.org/b", None, None),
                    ],
                )
                conn.execute("COPY links TO ? (FORMAT PARQUET)", [links])
                conn.execute("CREATE TABLE translations (filename VARCHAR, translation VARCHAR, model VARCHAR, generated_at VARCHAR)")
                conn.executemany(
                    "INSERT INTO translations VALUES (?, ?, ?, ?)",
                    [(scan, " Translation ", " model ", "2026-01-02T03:04:05"),
                     (other, "Other", None, None)],
                )
                conn.execute("COPY translations TO ? (FORMAT PARQUET)", [translations])
            expected_entities = load_scan_entities_from_parquet(links)
            expected_translations = load_scan_translations_from_parquet(translations)
            with document_lookup(links, translations) as conn:
                entities, texts = scan_data(conn, {scan})
                self.assertEqual(entities, {scan: expected_entities[scan]})
                self.assertEqual(texts, {scan: expected_translations[scan]})
                self.assertEqual(scan_data(conn, set()), ({}, {}))

    def test_nt_external_identifier_has_same_classification_as_nt_index(self):
        external = SimpleNamespace(context="NT", identifier="179762", URL=None)
        document = SimpleNamespace(
            external_ids=[SimpleNamespace(external=external)], nt_index=42
        )
        identifiers = document_identified_by_jsonld(document)
        self.assertEqual([item["content"] for item in identifiers], ["179762", "42"])
        expected = {
            "id": "https://id.globalise.nl/hdl:20.500.14722/thesaurus:bdb0e8ac-b1d7-47b6-84d0-cf99b667d051",
            "type": "Type",
            "_label": "NT Index Identifier",
        }
        self.assertEqual(
            [item["classified_as"] for item in identifiers], [expected, expected]
        )

        external.context = "OTHER"
        self.assertNotIn("classified_as", document_identified_by_jsonld(document)[0])

    def test_document_page_canvas_uses_inventory_manifest_uri(self):
        scan = SimpleNamespace(
            filename="NL-HaNA_1.04.02_1053_0001",
            na_identifier="na-1",
            width=1000,
            height=2000,
            languages=None,
            get_image_url=lambda size="max": "https://example.org/image.jpg",
        )
        document = SimpleNamespace(
            inventory=SimpleNamespace(inventory_number="1053"),
            pages=[
                SimpleNamespace(
                    index=0,
                    page=SimpleNamespace(
                        id="page-1",
                        page_or_folio_number=None,
                        recto_verso=None,
                        scan=scan,
                    ),
                )
            ],
        )

        parts = document_parts_jsonld(document, translations_parquet={})

        digitally_shown_by = parts[0]["shows"]["digitally_shown_by"]
        self.assertEqual(
            digitally_shown_by[1]["partOf"]["id"],
            "https://id.globalise.nl/hdl:20.500.14722/inventory:1053.manifest",
        )

    def test_document_export_uses_globalise_and_iiif_contexts(self):
        with Session(self.engine) as session:
            document = session.get(Document, "root")
            result = document_physical_to_jsonld(
                document, links_parquet={}, translations_parquet={}
            )

        self.assertEqual(
            result["@context"],
            [
                "https://iiif.io/api/presentation/3/context.json",
                "https://id.globalise.nl/hdl:20.500.14722/contexts/globalise.json",
            ],
        )

    def test_document_page_without_scan_has_no_canvas(self):
        document = SimpleNamespace(
            pages=[
                SimpleNamespace(
                    index=0,
                    page=SimpleNamespace(
                        id="page-1",
                        page_or_folio_number=None,
                        recto_verso=None,
                        scan=None,
                    ),
                )
            ]
        )

        parts = document_parts_jsonld(document, translations_parquet={})

        self.assertIsNone(parts[0]["shows"]["digitally_shown_by"])

    def test_inventory_and_document_exports_select_roots(self):
        emitted = {}

        def capture(data, path, *args, **kwargs):
            emitted[path] = data

        with (
            patch.object(export_documents, "create_engine", return_value=self.engine),
            patch.object(export_documents, "output_framed_json", side_effect=capture),
            patch.object(export_documents, "document_lookup", return_value=nullcontext(None)),
            patch.object(export_documents, "scan_data", return_value=({}, {})),
            patch.object(export_documents, "generate_hydra_index_pages") as index,
            patch.object(
                export_documents, "export_document_annotations"
            ) as annotations,
            patch("export.load_scan_entities_from_parquet", return_value={}),
        ):
            export_documents.export_documents(self.output.name, False, None, None)

        self.assertIn("inventory/1054.json", emitted)
        inventory_parts = emitted["inventory/1053.json"]["part"]
        self.assertEqual([part["_label"] for part in inventory_parts], ["Root"])
        self.assertEqual(
            [path for path in emitted if path.startswith("document/")],
            ["document/root.json"],
        )
        root = emitted["document/root.json"]
        child = root["part"][0]
        self.assertEqual(child["id"], root["id"] + "#document-child")
        self.assertEqual(child["part"][0]["id"], root["id"] + "#document-grandchild")
        document_members = index.call_args_list[-1].args[0]
        self.assertEqual([member["title"] for member in document_members], ["Root"])
        self.assertEqual([doc.title for doc in annotations.call_args.args[0]], ["Root"])

    def test_manifest_selects_only_segmentation_ranges_at_every_level(self):
        emitted = {}

        def capture(data, path, *args, **kwargs):
            emitted[path] = data

        with Session(self.engine) as session:
            inventory = session.get(Inventory, "inventory")
            root = session.get(Document, "root")
            segmentation = session.get(DocumentIdentificationMethod, "segmentation")
            manual = session.get(DocumentIdentificationMethod, "manual")
            child = Document(
                id="seg-child",
                title="Seg child",
                inventory=inventory,
                method=segmentation,
                part_of=root,
            )
            grandchild = Document(
                id="seg-grandchild",
                title="Seg grandchild",
                inventory=inventory,
                method=segmentation,
                part_of=child,
            )
            manual_child = Document(
                id="manual-child",
                title="Manual child",
                inventory=inventory,
                method=manual,
                part_of=child,
            )
            hidden_descendant = Document(
                id="hidden",
                title="Hidden",
                inventory=inventory,
                method=segmentation,
                part_of=manual_child,
            )
            session.add_all([grandchild, hidden_descendant])
            session.commit()

        with (
            patch.object(export_manifests, "create_engine", return_value=self.engine),
            patch.object(export_manifests, "output_framed_json", side_effect=capture),
        ):
            export_manifests.export_all_manifests("unused", False, None, None)

        self.assertIn("1054.manifest.json", emitted)
        ranges = emitted["1053.manifest.json"]["structures"][0]["items"]
        self.assertEqual([item["label"]["en"] for item in ranges], [["Root"]])
        self.assertEqual(
            [item["label"]["en"] for item in ranges[0]["items"]], [["Seg child"]]
        )
        child = ranges[0]["items"][0]
        self.assertEqual(child["label"]["en"], ["Seg child"])
        self.assertEqual(
            [item["label"]["en"] for item in child["items"]], [["Seg grandchild"]]
        )
        root_uri = ranges[0]["seeAlso"][0]["id"]
        self.assertEqual(child["seeAlso"][0]["id"], root_uri + "#document-seg-child")
        self.assertEqual(
            child["items"][0]["seeAlso"][0]["id"],
            root_uri + "#document-seg-grandchild",
        )

        with Session(self.engine) as session:
            inventory = session.get(Inventory, "inventory")
            manifest = inventory_to_manifest_jsonld(
                inventory, "https://example.org/manifest"
            )
            self.assertEqual(
                [item["label"]["en"] for item in manifest["structures"][0]["items"]],
                [["Root"]],
            )

    def test_manifest_with_only_non_segmentation_documents_has_no_structures(self):
        with Session(self.engine) as session:
            inventory = session.get(Inventory, "empty")
            manual = session.get(DocumentIdentificationMethod, "manual")
            session.add(Document(id="manual-only", inventory=inventory, method=manual))
            session.flush()
            manifest = inventory_to_manifest_jsonld(
                inventory, "https://example.org/manifest"
            )
            self.assertNotIn("structures", manifest)

    def test_document_export_emits_annotation_files(self):
        emitted = {}

        with tempfile.TemporaryDirectory() as directory:
            parquet = f"{directory}/inventory.parquet"
            with duckdb.connect() as conn:
                conn.execute(
                    "COPY (SELECT NULL::VARCHAR AS annotation_id, "
                    "NULL::VARCHAR AS classified_as, NULL::BIGINT AS offset_scan, "
                    "NULL::VARCHAR AS filename "
                    "WHERE false) TO ? (FORMAT PARQUET)",
                    [parquet],
                )
            with (
                patch.object(
                    export_documents, "create_engine", return_value=self.engine
                ),
                patch.object(export_documents, "document_lookup", return_value=nullcontext(None)),
                patch.object(export_documents, "scan_data", return_value=({}, {})),
                patch.object(
                    export_documents,
                    "output_framed_json",
                    side_effect=lambda data, path, **kwargs: emitted.update(
                        {path: data}
                    ),
                ),
                patch.object(export_documents, "generate_hydra_index_pages"),
                patch.object(
                    export_documents,
                    "export_document_annotations",
                    side_effect=lambda docs, emit: export_document_annotations(
                        docs, emit, parquet
                    ),
                ),
                patch("export.load_scan_entities_from_parquet", return_value={}),
            ):
                export_documents.export_documents(self.output.name, False, None, None)

        self.assertEqual(len(emitted["document/root.annotations.json"]["member"]), 16)
        self.assertEqual(emitted["document/root.annotations.per_name.json"]["total"], 0)
        self.assertEqual(
            emitted["document/root.annotations.events/page-1.json"]["items"], []
        )

    def test_s3_annotation_uploads_finish_before_document_index(self):
        emitted = {}
        lock = Lock()

        def capture(data, path, **kwargs):
            with lock:
                emitted[path] = data

        def index(members, **kwargs):
            if kwargs["cat_title"] == "Document Collection":
                self.assertIn("document/root.annotations.events/page-1.json", emitted)
                self.assertEqual(
                    len(
                        [
                            path
                            for path in emitted
                            if path.startswith("document/root.annotations")
                        ]
                    ),
                    33,
                )

        with tempfile.TemporaryDirectory() as directory:
            parquet = f"{directory}/inventory.parquet"
            with duckdb.connect() as conn:
                conn.execute(
                    "COPY (SELECT NULL::VARCHAR AS annotation_id, "
                    "NULL::VARCHAR AS classified_as, NULL::BIGINT AS offset_scan, "
                    "NULL::VARCHAR AS filename "
                    "WHERE false) TO ? (FORMAT PARQUET)",
                    [parquet],
                )
            with (
                patch.object(
                    export_documents, "create_engine", return_value=self.engine
                ),
                patch.object(export_documents, "document_lookup", return_value=nullcontext(None)),
                patch.object(export_documents, "scan_data", return_value=({}, {})),
                patch.object(
                    export_documents, "output_framed_json", side_effect=capture
                ),
                patch.object(
                    export_documents, "generate_hydra_index_pages", side_effect=index
                ),
                patch.object(
                    export_documents,
                    "export_document_annotations",
                    side_effect=lambda docs, emit: export_document_annotations(
                        docs, emit, parquet
                    ),
                ),
                patch("export.load_scan_entities_from_parquet", return_value={}),
            ):
                export_documents.export_documents(
                    self.output.name, False, object(), SimpleNamespace(bucket="test"), 2
                )

    def test_scan_range_fragments_are_unique_and_match_manifest_identifiers(self):
        scan = SimpleNamespace(
            filename="NL-HaNA_1.04.02_1053_0001",
            width=100,
            height=200,
            languages=None,
            get_image_url=lambda size: "https://example.org/image",
        )
        page = SimpleNamespace(id="page", scan=scan, scan_id="scan", recto_verso=None)

        def doc(identifier, children=(), pages=True, method="Segmentation model"):
            return SimpleNamespace(
                id=identifier,
                title=identifier,
                inventory=SimpleNamespace(inventory_number="1053"),
                method=SimpleNamespace(name=method),
                part_of_id=None,
                location=None,
                pages=[SimpleNamespace(page=page, index=0)] if pages else [],
                sub_documents=list(children),
                external_ids=[],
                document_types_linked=[],
            )

        grandchild = doc("c")
        child_a = doc("a", [grandchild])
        child_b = doc("b")
        no_scan = doc("no/scan", pages=False)
        ranged = doc("range")
        excluded = doc("0", method="Manual")
        scan2 = SimpleNamespace(
            filename="NL-HaNA_1.04.02_1053_0002",
            width=100,
            height=200,
            languages=None,
            get_image_url=lambda size: "https://example.org/image",
        )
        page2 = SimpleNamespace(
            id="page2", scan=scan2, scan_id="scan2", recto_verso=None
        )
        ranged.pages.append(SimpleNamespace(page=page2, index=1))
        root = doc("root", [child_b, no_scan, ranged, child_a, excluded])
        root.pages.append(SimpleNamespace(page=page2, index=1))
        physical = document_physical_to_jsonld(root, links_parquet={})
        children = {part["_label"]: part for part in physical["part"] if "id" in part}
        root_id = physical["id"]
        self.assertEqual(children["a (Document)"]["id"], root_id + "#0001-0001-2")
        self.assertEqual(children["b (Document)"]["id"], root_id + "#0001-0001-3")
        self.assertEqual(children["range (Document)"]["id"], root_id + "#0001-0002")
        self.assertEqual(
            children["no/scan (Document)"]["id"], root_id + "#document-no%2Fscan"
        )
        nested = children["a (Document)"]["part"][0]
        self.assertEqual(nested["id"], root_id + "#0001-0001-4")
        self.assertNotIn("referred_to_by", nested["carries"])
        self.assertEqual(urldefrag(nested["id"]).url, root_id)

        doc_range = create_document_range(root, "1053")
        self.assertEqual(doc_range["seeAlso"][0]["id"], root_id)
        child_ranges = {
            item["label"]["en"][0]: item
            for item in doc_range["items"]
            if item["type"] == "Range"
        }
        self.assertNotIn("0", child_ranges)
        ids = [doc_range["id"]] + [item["id"] for item in child_ranges.values()]
        nested_range = next(
            item for item in child_ranges["a"]["items"] if item["type"] == "Range"
        )
        ids.append(nested_range["id"])
        self.assertEqual(len(ids), len(set(ids)))
        for identifier, item in child_ranges.items():
            metadata = next(
                m for m in item["metadata"] if m["label"]["en"] == ["Identifier"]
            )
            self.assertEqual(
                root_id.rsplit("/document:", 1)[0]
                + "/document:"
                + metadata["value"]["none"][0],
                children[f"{identifier} (Document)"]["id"],
            )
            self.assertEqual(
                item["seeAlso"][0]["id"], children[f"{identifier} (Document)"]["id"]
            )
        self.assertEqual(nested_range["seeAlso"][0]["id"], nested["id"])

        root.sub_documents.reverse()
        reordered = document_physical_to_jsonld(root, links_parquet={})
        reordered_ids = {
            part["_label"]: part["id"] for part in reordered["part"] if "id" in part
        }
        self.assertEqual(
            reordered_ids, {label: part["id"] for label, part in children.items()}
        )

    def test_scan_translations_are_embedded_in_document_and_subdocument_pages(self):
        with tempfile.TemporaryDirectory() as directory:
            parquet = f"{directory}/translations.parquet"
            with duckdb.connect() as conn:
                conn.execute(
                    "COPY (SELECT "
                    "'NL-HaNA_1.04.02_3598_0005'::VARCHAR AS filename, "
                    "'3598'::VARCHAR AS inventory, "
                    "'Incoming letter book from Makassar, received 1782'::VARCHAR AS translation, "
                    "'claude-haiku-5-5'::VARCHAR AS model, "
                    "TIMESTAMPTZ '2026-11-07 22:41:25+01' AS generated_at "
                    "UNION ALL SELECT "
                    "'NL-HaNA_1.04.02_3598_0006', '3598', '   ', 'claude-haiku-5-5', "
                    "TIMESTAMPTZ '2026-11-07 22:41:25+01') TO ? (FORMAT PARQUET)",
                    [parquet],
                )
            load_scan_translations_from_parquet.cache_clear()
            translations = load_scan_translations_from_parquet(parquet)
            self.assertEqual(
                translations,
                {
                    "NL-HaNA_1.04.02_3598_0005": {
                        "translation": "Incoming letter book from Makassar, received 1782",
                        "model": "claude-haiku-5-5",
                        "generated_at": "2026-11-07T22:41:25+01:00",
                    }
                },
            )

            scan_with_trans = SimpleNamespace(
                filename="NL-HaNA_1.04.02_3598_0005",
                na_identifier="na-5",
                width=100,
                height=200,
                languages="nld",
                get_image_url=lambda size="max": "https://example.org/image5",
            )
            scan_without_trans = SimpleNamespace(
                filename="NL-HaNA_1.04.02_3598_0006",
                na_identifier="na-6",
                width=100,
                height=200,
                languages="nld",
                get_image_url=lambda size="max": "https://example.org/image6",
            )
            page_with_trans = SimpleNamespace(
                id="p5",
                scan=scan_with_trans,
                scan_id="s5",
                page_or_folio_number="5",
                recto_verso=None,
            )
            page_without_trans = SimpleNamespace(
                id="p6",
                scan=scan_without_trans,
                scan_id="s6",
                page_or_folio_number="6",
                recto_verso=None,
            )
            subdoc = SimpleNamespace(
                id="sub-1",
                title="Subdoc",
                inventory=SimpleNamespace(inventory_number="3598"),
                document_types_linked=[],
                external_ids=[],
                pages=[SimpleNamespace(page=page_with_trans, index=0)],
                sub_documents=[],
                location=None,
            )
            doc = SimpleNamespace(
                id="doc-1",
                title="Root Doc",
                inventory=SimpleNamespace(inventory_number="3598"),
                document_types_linked=[],
                external_ids=[],
                pages=[
                    SimpleNamespace(page=page_with_trans, index=0),
                    SimpleNamespace(page=page_without_trans, index=1),
                ],
                sub_documents=[subdoc],
                location=None,
            )

            result = document_physical_to_jsonld(
                doc, links_parquet={}, translations_parquet=parquet
            )
            subdoc_part, root_page_5, root_page_6 = result["part"]
            expected_translation = [
                {
                    "type": "LinguisticObject",
                    "_label": "Translation of NL-HaNA_1.04.02_3598_0005",
                    "classified_as": [
                        {
                            "id": "http://vocab.getty.edu/aat/300027389",
                            "type": "Type",
                            "_label": "Translation",
                        }
                    ],
                    "language": [
                        {
                            "id": "http://vocab.getty.edu/aat/300388277",
                            "type": "Language",
                            "_label": "English",
                        }
                    ],
                    "content": "Incoming letter book from Makassar, received 1782",
                    "assigned_by": [
                        {
                            "type": "AttributeAssignment",
                            "carried_out_by": [
                                {
                                    "type": "DigitalObject",
                                    "_label": "claude-haiku-5-5",
                                    "classified_as": [
                                        {
                                            "id": "http://vocab.getty.edu/aat/300426696",
                                            "type": "Type",
                                            "_label": "Software",
                                        }
                                    ],
                                }
                            ],
                            "timespan": {
                                "type": "TimeSpan",
                                "begin_of_the_begin": "2026-11-07T22:41:25+01:00",
                                "end_of_the_end": "2026-11-07T22:41:25+01:00",
                            },
                        }
                    ],
                }
            ]
            self.assertEqual(
                root_page_5["carries"]["digitally_carried_by"],
                {
                    "type": "DigitalObject",
                    "_label": "PageXML + Plain Text",
                    "part_of": [
                        {
                            "id": "https://doi.org/10.34894/50ZYWS",
                            "type": "DigitalObject",
                            "_label": 'GLOBALISE project, 2026, "VOC transcriptions v2 - GLOBALISE", https://doi.org/10.34894/50ZYWS, DataverseNL, V1',
                        }
                    ],
                },
            )
            self.assertEqual(
                root_page_5["carries"]["referred_to_by"], expected_translation
            )
            self.assertNotIn("referred_to_by", root_page_6["carries"])
            self.assertEqual(
                subdoc_part["part"][0]["carries"]["referred_to_by"],
                expected_translation,
            )


if __name__ == "__main__":
    unittest.main()
