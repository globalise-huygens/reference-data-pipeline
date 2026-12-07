"""
Export IIIF Manifests for all inventories in the database.

Writes gzipped or plain JSON files, either to disk or directly to an
S3-compatible object store, following the same conventions as the rest of
the pipeline's `convert_to_json.py`.
"""

import argparse
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from sqlalchemy import create_engine, func
from sqlalchemy.orm import Session, selectinload
from tqdm import tqdm

from utils import (
    add_s3_arguments,
    build_s3_upload_config,
    create_s3_client,
    output_framed_json,
)
from models import (
    Document,
    Document2DocumentType,
    Document2ExternalID,
    Inventory,
    Page2Document,
    Settlement,
)
from export import (
    SEGMENTATION_ROOT_DOCUMENT,
    SEGMENTATION_ROOT_DOCUMENTS,
    inventory_to_manifest_jsonld,
)

DATABASE_URL = os.environ.get("DATABASE_URL", "sqlite:///globalise_documents.db")
BASE_URI = "https://id.globalise.nl/hdl:20.500.14722"


def export_all_manifests(output_dir, gzipped, s3_client, s3_config):
    engine = create_engine(DATABASE_URL, echo=False)
    session = Session(engine)

    total = session.query(func.count(Inventory.id)).scalar()
    print(f"Exporting manifests for {total} inventories to {output_dir}/")

    documents = selectinload(SEGMENTATION_ROOT_DOCUMENTS)
    inventory_ids = [row[0] for row in session.query(Inventory.id).all()]

    t0 = time.time()
    prefix = getattr(s3_config, "prefix", "") or "" if s3_config else ""
    for inventory_id in tqdm(inventory_ids, desc="Exporting manifests", unit="manifest"):
        inventory = session.query(Inventory).options(
            documents.selectinload(SEGMENTATION_ROOT_DOCUMENT.sub_documents)
            .selectinload(Document.pages)
            .selectinload(Page2Document.page),
            documents.selectinload(SEGMENTATION_ROOT_DOCUMENT.document_types_linked)
            .selectinload(Document2DocumentType.document_type),
            documents.selectinload(SEGMENTATION_ROOT_DOCUMENT.external_ids)
            .selectinload(Document2ExternalID.external),
            documents.selectinload(SEGMENTATION_ROOT_DOCUMENT.location)
            .selectinload(Settlement.labels),
        ).filter(Inventory.id == inventory_id).one()
        inv_num = inventory.inventory_number
        manifest_uri = f"{BASE_URI}/inventory:{inv_num}.manifest"
        manifest = inventory_to_manifest_jsonld(inventory, manifest_uri)

        rel_path = (
            f"inventory/{inv_num}.manifest.json"
            if s3_client and s3_config and not prefix.rstrip("/").endswith("inventory")
            else f"{inv_num}.manifest.json"
        )

        output_framed_json(
            manifest,
            rel_path,
            output_dir,
            gzipped,
            s3_client,
            s3_config,
        )
        del inventory, manifest
        session.expunge_all()

    elapsed = time.time() - t0
    target_desc = (
        f"s3://{s3_config.bucket}/{prefix}{'inventory/' if not prefix.rstrip('/').endswith('inventory') else ''}"
        if s3_client and s3_config
        else f"{output_dir}/"
    )
    print(f"\nDone. {total} manifests written to {target_desc} in {elapsed:.1f}s")

    session.close()


def parse_args():
    parser = argparse.ArgumentParser(description="Export IIIF Manifests.")
    parser.add_argument(
        "output_dir",
        nargs="?",
        default=os.environ.get("MANIFEST_OUTPUT_DIR", "data/output/s3/inventory"),
        help="Base local output directory (default: data/output/s3/inventory, or MANIFEST_OUTPUT_DIR env var)",
    )
    parser.add_argument(
        "--gzipped", action="store_true", help="Output gzipped JSON files"
    )
    add_s3_arguments(parser)
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    s3_config = build_s3_upload_config(args)
    s3_client = create_s3_client(s3_config) if s3_config else None
    export_all_manifests(args.output_dir, args.gzipped, s3_client, s3_config)
