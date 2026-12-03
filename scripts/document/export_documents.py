"""
Export individual CuratedHolding and HumanMadeObject JSON-LD records.

These are the objects currently returned directly from models by `inventory_to_jsonld`
and `document_physical_to_jsonld` and embedded inside `rdfs:seeAlso` links.
This script serializes these individual entities either to disk or directly
to an S3-compatible object store, following the same conventions as the
rest of the pipeline's `convert_to_json.py`.

Output paths (relative to --output-dir):
  document/<document_id>.json
  document/<document_id>.annotations.json
  document/<document_id>.annotations.<category>.json
  document/<document_id>.annotations.<category>/page-<number>.json
  inventory/<inventory_number>.json
"""

import argparse
import os
import sys
import time
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from contextlib import contextmanager

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from functools import partial
from typing import Any, Callable, Dict, Iterator

from sqlalchemy import create_engine
from sqlalchemy.orm import Session, selectinload
from tqdm import tqdm

from utils import (
    add_s3_arguments,
    build_s3_upload_config,
    create_s3_client,
    output_framed_json,
    generate_hydra_index_pages,
)
from models import (
    Document,
    Document2DocumentType,
    Document2ExternalID,
    Inventory,
    Page,
    Page2Document,
    Series,
    Settlement,
)
from export import (
    document_physical_to_jsonld,
    inventory_to_jsonld,
    inventory_to_annotations_jsonld,
    get_annotationcollections_for_inventory,
    series_to_jsonld,
    get_document_id,
    SEGMENTATION_ROOT_DOCUMENTS,
    SEGMENTATION_ROOT_FILTER,
)
from document_annotations import export_document_annotations

DATABASE_URL = os.environ.get("DATABASE_URL", "sqlite:///globalise_documents.db")
BASE_URI = "https://id.globalise.nl/hdl:20.500.14722"


@contextmanager
def concurrent_annotation_emitter(
    emit: Callable[[dict, str], None], workers: int
) -> Iterator[Callable[[dict, str], None]]:
    """Bound concurrent writes and preserve submission order for the same path."""
    if workers < 1:
        raise ValueError("annotation upload workers must be positive")
    if workers == 1:
        yield emit
        return

    with ThreadPoolExecutor(max_workers=workers) as executor:
        pending: dict[Future[None], str] = {}
        paths: dict[str, Future[None]] = {}

        def finish(future: Future[None]) -> None:
            future.result()
            path = pending.pop(future)
            del paths[path]

        def submit(data: dict, path: str) -> None:
            if path in paths:
                finish(paths[path])
            if len(pending) >= workers * 2:
                completed, _ = wait(pending, return_when=FIRST_COMPLETED)
                for future in completed:
                    finish(future)
            future = executor.submit(emit, data, path)
            pending[future] = path
            paths[path] = future

        yield submit
        while pending:
            completed, _ = wait(pending, return_when=FIRST_COMPLETED)
            for future in completed:
                finish(future)


def natural_inv_sort_key(inv):
    """Sort inventory numbers naturally: numeric prefix then alphabetic suffix."""
    s = getattr(inv, "inventory_number", None) or ""
    i = 0
    while i < len(s) and s[i].isdigit():
        i += 1
    num = int(s[:i]) if i > 0 else 0
    suffix = s[i:].upper()
    return (num, suffix)


def build_nested_series_member(s) -> Dict[str, Any]:
    """
    Recursively build the full embedded structure for a Series and its sub-series/inventories.

    Examples:
        >>> from types import SimpleNamespace
        >>> inv = SimpleNamespace(inventory_number="1234")
        >>> sub_series = SimpleNamespace(id="sub1", title="Sub Series", sub_series=[], inventories=[inv], part_of_id="p1", part_of=None)
        >>> series = SimpleNamespace(id="root1", title="Root Series", sub_series=[sub_series], inventories=[], part_of_id=None, part_of=None)
        >>> res = build_nested_series_member(series)
        >>> res["_label"]
        'Root Series'
        >>> "member_of" in res
        False
        >>> len(res["member"])
        1
        >>> res["member"][0]["_label"]
        'Sub Series'
        >>> res["member"][0]["member"][0]["_label"]
        'Inventory 1234'
    """
    s_data = series_to_jsonld(s)
    if not s_data:
        return {}

    # Remove 'member_of' if it exists since we're nesting top-down
    if "member_of" in s_data:
        del s_data["member_of"]

    members = []
    for sub_s in sorted(
        getattr(s, "sub_series", None) or [],
        key=lambda x: getattr(x, "title", "") or "",
    ):
        members.append(build_nested_series_member(sub_s))

    for inv in sorted(getattr(s, "inventories", None) or [], key=natural_inv_sort_key):
        members.append(
            {
                "id": f"https://id.globalise.nl/hdl:20.500.14722/inventory:{inv.inventory_number}",
                "type": "CuratedHolding",
                "_label": f"Inventory {inv.inventory_number}",
                "identified_by": [
                    {
                        "type": "Identifier",
                        "classified_as": [
                            {
                                "id": "http://vocab.getty.edu/aat/300312355",
                                "type": "Type",
                                "_label": "Accession number",
                            }
                        ],
                        "content": inv.inventory_number,
                    }
                ],
                "title": [
                    {"type": "Title", "content": title.title}
                    for title in getattr(inv, "titles", [])
                ],
            }
        )

    if members:
        s_data["member"] = members

    return s_data


# Independently runnable export stages, in execution order.
STAGES = ("inventories", "series", "documents", "annotations", "document-index")
DOCUMENT_STAGES = {"documents", "annotations", "document-index"}


def export_documents(
    output_dir,
    gzipped,
    s3_client,
    s3_config,
    annotation_upload_workers=4,
    stages=STAGES,
):
    if annotation_upload_workers < 1:
        raise ValueError("annotation upload workers must be positive")

    stages = set(stages)
    unknown = stages - set(STAGES)
    if unknown:
        raise ValueError(f"unknown stages: {', '.join(sorted(unknown))}")

    engine = create_engine(DATABASE_URL, echo=False)
    session = Session(engine)

    emit = partial(
        output_framed_json,
        output_dir=output_dir,
        gzipped=gzipped,
        s3_client=s3_client,
        s3_config=s3_config,
    )
    use_bucket = bool(s3_client and s3_config and getattr(s3_config, "bucket", None))

    if "inventories" in stages:
        export_inventories(session, emit)
    if "series" in stages:
        export_series_set(session, emit)
    if stages & DOCUMENT_STAGES:
        documents = load_documents(session, use_bucket)
        if "documents" in stages:
            export_document_records(documents, emit)
        if "annotations" in stages:
            export_annotations(
                documents, emit, annotation_upload_workers if use_bucket else 1
            )
        if "document-index" in stages:
            export_document_index(documents, emit)

    print("\nDone.")
    session.close()


def export_inventories(session, emit):
    print("Loading inventories...")
    inventories = (
        session.query(Inventory)
        .options(
            selectinload(Inventory.titles),
            selectinload(Inventory.member_of_series),
            selectinload(SEGMENTATION_ROOT_DOCUMENTS),
            selectinload(Inventory.scans),
        )
        .all()
    )
    inventories.sort(key=natural_inv_sort_key)
    print(f"Loaded {len(inventories)} inventories.")

    t0 = time.time()

    # 1. Export Inventories
    for inventory in tqdm(inventories, desc="Exporting inventories", unit="inventory"):
        inv_data = inventory_to_jsonld(inventory)
        emit(inv_data, os.path.join("inventory", f"{inventory.inventory_number}.json"))

        # Export .annotations Set for the inventory
        ann_data = inventory_to_annotations_jsonld(inventory)
        emit(
            ann_data,
            os.path.join("inventory", f"{inventory.inventory_number}.annotations.json"),
        )

        # Export individual AnnotationCollections (.annotations.transcriptions, .annotations.entities, .annotations.events)
        ann_collections = get_annotationcollections_for_inventory(inventory)
        for collection_type, collection_data in zip(
            ["transcriptions", "entities", "events"], ann_collections
        ):
            emit(
                collection_data,
                os.path.join(
                    "inventory",
                    f"{inventory.inventory_number}.annotations.{collection_type}.json",
                ),
            )

    elapsed_inv = time.time() - t0
    print(f"Exported {len(inventories)} inventories in {elapsed_inv:.1f}s.")

    # Generate Hydra index pages for inventories
    inv_members = []
    for inv in inventories:
        title_str = f"Inventory {inv.inventory_number}"
        if getattr(inv, "titles", None):
            t_list = [t.title for t in inv.titles if getattr(t, "title", None)]
            if t_list:
                title_str = f"Inventory {inv.inventory_number}: {'; '.join(t_list)}"
        inv_members.append(
            {
                "@id": f"{BASE_URI}/inventory:{inv.inventory_number}",
                "@type": "CuratedHolding",
                "title": title_str,
            }
        )
    print(f"Generating Hydra index pages for {len(inv_members)} inventories...")
    generate_hydra_index_pages(
        inv_members,
        cat_title="Inventory Collection",
        m_type="CuratedHolding",
        c_uri="http://www.cidoc-crm.org/cidoc-crm/E78_Curated_Holding",
        uri_prefix="inventory:",
        emit_fn=emit,
        page_size=1000,
        base_uri=BASE_URI,
    )


def export_series_set(session, emit):
    # Export the top-level global Set of all top-level series
    print("Loading Series for global Set...")
    series_all = (
        session.query(Series)
        .options(selectinload(Series.sub_series), selectinload(Series.inventories))
        .all()
    )
    print(f"Loaded {len(series_all)} series records.")

    print("Generating top level Set metadata...")
    top_level_series = [s for s in series_all if s.part_of_id is None]
    top_level_series.sort(key=lambda x: x.title or "")

    set_data = {
        "@context": "https://linked.art/ns/v1/linked-art.json",
        "id": "https://id.globalise.nl/hdl:20.500.14722/inventory:set",
        "type": "Set",
        "_label": "Set of the Globalise corpus",
        "identified_by": [
            {
                "type": "Name",
                "classified_as": [
                    {
                        "id": "http://vocab.getty.edu/aat/300404670",
                        "type": "Type",
                        "_label": "Primary Name",
                    }
                ],
                "content": "Set of all VOC inventories that are part of the Globalise corpus",
            }
        ],
        "member": [build_nested_series_member(s) for s in top_level_series],
        "subject_of": [
            {
                "type": "LinguisticObject",
                "digitally_carried_by": [
                    {
                        "type": "DigitalObject",
                        "access_point": [
                            {
                                "id": "https://id.globalise.nl/hdl:20.500.14722/inventory:collection",
                                "type": "DigitalObject",  # Also Manifest?
                                "_label": "IIIF Collection of all inventories in the Globalise corpus",
                            }
                        ],
                        "conforms_to": [
                            {
                                "id": "http://iiif.io/api/presentation/",
                                "type": "InformationObject",
                            }
                        ],
                        "format": "application/ld+json;profile='http://iiif.io/api/presentation/3/context.json'",
                    }
                ],
            },
        ],
    }
    emit(set_data, os.path.join("inventory", "set.json"))
    print("Exported global Set object.")


def load_documents(session, use_bucket):
    print("Loading documents...")
    doc_query = session.query(Document).filter(SEGMENTATION_ROOT_FILTER)
    if not use_bucket:
        print("Writing to disk: filtering documents to inventories 1053 and 3598...")
        doc_query = doc_query.join(Document.inventory).filter(
            Inventory.inventory_number.in_(["1053", "3598"])
        )
    else:
        print("Bucket specified: exporting all documents...")

    documents = doc_query.options(
        selectinload(Document.document_types_linked).selectinload(
            Document2DocumentType.document_type
        ),
        selectinload(Document.external_ids).selectinload(Document2ExternalID.external),
        selectinload(Document.location).selectinload(Settlement.labels),
        selectinload(Document.inventory).selectinload(Inventory.scans),
        selectinload(Document.pages)
        .selectinload(Page2Document.page)
        .selectinload(Page.scan),
        selectinload(Document.sub_documents)
        .selectinload(Document.pages)
        .selectinload(Page2Document.page)
        .selectinload(Page.scan),
        selectinload(Document.evidence),
    ).all()

    total_docs = len(documents)
    print(f"Loaded {total_docs} documents.")
    return documents


def export_document_records(documents, emit):
    # How to save 500K files?
    t1 = time.time()
    for doc in tqdm(documents, desc="Exporting documents", unit="document"):
        doc_id = get_document_id(doc)
        doc_data = document_physical_to_jsonld(doc)
        emit(doc_data, os.path.join("document", f"{doc_id}.json"))
    print(f"Exported {len(documents)} documents in {time.time() - t1:.1f}s.")


def export_annotations(documents, emit, workers):
    t1 = time.time()
    print("Exporting document annotation collections...")
    with concurrent_annotation_emitter(emit, workers) as annotation_emit:
        export_document_annotations(documents, annotation_emit)
        if workers > 1:
            print("Waiting for remaining document annotation uploads...")

    print(f"Exported document annotations in {time.time() - t1:.1f}s.")


def export_document_index(documents, emit):
    # Generate Hydra index pages for documents
    doc_members = []
    for doc in documents:
        doc_id = get_document_id(doc)
        doc_members.append(
            {
                "@id": f"{BASE_URI}/document:{doc_id}",
                "@type": "PhysicalHumanMadeThing",
                "title": getattr(doc, "title", None) or f"Document {doc_id}",
            }
        )
    print(f"Generating Hydra index pages for {len(doc_members)} documents...")
    generate_hydra_index_pages(
        doc_members,
        cat_title="Document Collection",
        m_type="PhysicalHumanMadeThing",
        c_uri="http://www.cidoc-crm.org/cidoc-crm/E24_Physical_Human-Made_Thing",
        uri_prefix="document:",
        emit_fn=emit,
        page_size=1000,
        base_uri=BASE_URI,
    )


def parse_args():
    parser = argparse.ArgumentParser(
        description="Export document/inventory/series JSON-LD records."
    )
    parser.add_argument(
        "output_dir",
        nargs="?",
        default=os.environ.get("DOCUMENTS_OUTPUT_DIR", "data/output/s3"),
        help="Base local output directory (default: data/output/s3, or DOCUMENTS_OUTPUT_DIR env var)",
    )
    parser.add_argument(
        "--gzipped", action="store_true", help="Output gzipped JSON files"
    )
    parser.add_argument(
        "--annotation-upload-workers",
        type=positive_workers,
        default=os.environ.get("DOCUMENT_ANNOTATION_UPLOAD_WORKERS", "4"),
        help="Concurrent S3 uploads for document annotations (default: 4; 1 disables concurrency).",
    )
    parser.add_argument(
        "--stage",
        action="append",
        choices=STAGES,
        help="Run only this stage; repeatable (default: all stages).",
    )
    add_s3_arguments(parser)
    return parser.parse_args()


def positive_workers(value: str) -> int:
    try:
        workers = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be a positive integer") from exc
    if workers < 1:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return workers


if __name__ == "__main__":
    args = parse_args()
    s3_config = build_s3_upload_config(args)
    s3_client = create_s3_client(s3_config) if s3_config else None
    export_documents(
        args.output_dir,
        args.gzipped,
        s3_client,
        s3_config,
        args.annotation_upload_workers,
        args.stage or STAGES,
    )
