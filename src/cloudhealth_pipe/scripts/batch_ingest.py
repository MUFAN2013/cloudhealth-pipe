"""Batch ingestion CLI for Synthea FHIR R4 Bundle JSON files."""

import argparse
import json
import sys
import time
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path

import httpx

from cloudhealth_pipe.models.fhir import FhirBundle, IngestResponse
from cloudhealth_pipe.services.normalizer import ClinicalStore, ingest_bundle

METADATA_PREFIXES = ("hospitalInformation", "practitionerInformation")


@dataclass
class BatchSummary:
    """Aggregate metrics captured during a batch ingestion run."""

    files_scanned: int = 0
    files_ingested: int = 0
    files_failed: int = 0
    processed_resources: int = 0
    created_resources: int = 0
    updated_resources: int = 0
    skipped_resources: int = 0
    validation_errors: int = 0
    elapsed_seconds: float = 0.0
    resource_counts: Counter[str] = field(default_factory=Counter)
    skipped_types: Counter[str] = field(default_factory=Counter)
    sample_patient_ids: list[str] = field(default_factory=list)


def discover_patient_bundles(input_dir: Path, limit: int | None = None) -> list[Path]:
    """Return sorted Synthea patient FHIR bundle JSON paths, excluding metadata files."""
    files = sorted(
        path
        for path in input_dir.glob("*.json")
        if not path.name.startswith(METADATA_PREFIXES)
    )
    if limit is not None:
        return files[:limit]
    return files


def _record_response(summary: BatchSummary, result: IngestResponse) -> None:
    summary.files_ingested += 1
    summary.processed_resources += result.processed_count
    summary.created_resources += result.created_count
    summary.updated_resources += result.updated_count
    summary.skipped_resources += result.skipped_count
    summary.validation_errors += result.error_count
    summary.resource_counts.update(result.resource_counts)
    summary.skipped_types.update(result.skipped_resource_types)
    for pid in result.patient_ids:
        if len(summary.sample_patient_ids) < 5:
            summary.sample_patient_ids.append(pid)


def run_batch_ingest(
    input_dir: Path,
    api_url: str | None = None,
    limit: int | None = None,
    timeout_seconds: float = 60.0,
) -> BatchSummary:
    """Ingest Synthea FHIR R4 bundles either via HTTP API or directly in-process."""
    bundle_paths = discover_patient_bundles(input_dir, limit=limit)
    summary = BatchSummary(files_scanned=len(bundle_paths))
    if not bundle_paths:
        return summary

    start = time.perf_counter()

    if api_url:
        endpoint = f"{api_url.rstrip('/')}/v1/ingest/fhir"
        with httpx.Client(timeout=timeout_seconds) as client:
            for path in bundle_paths:
                try:
                    raw_payload = json.loads(path.read_text(encoding="utf-8"))
                    response = client.post(endpoint, json=raw_payload)
                    response.raise_for_status()
                    result = IngestResponse.model_validate(response.json())
                    _record_response(summary, result)
                except (OSError, ValueError, httpx.HTTPError) as exc:
                    summary.files_failed += 1
                    print(f"[ERROR] {path.name}: {exc}", file=sys.stderr)
    else:
        local_store = ClinicalStore()
        for path in bundle_paths:
            try:
                raw_payload = json.loads(path.read_text(encoding="utf-8"))
                bundle = FhirBundle.model_validate(raw_payload)
                result = ingest_bundle(bundle, local_store)
                _record_response(summary, result)
            except (OSError, ValueError) as exc:
                summary.files_failed += 1
                print(f"[ERROR] {path.name}: {exc}", file=sys.stderr)

    summary.elapsed_seconds = time.perf_counter() - start
    return summary


def build_parser() -> argparse.ArgumentParser:
    """Configure CLI arguments for batch ingestion."""
    parser = argparse.ArgumentParser(
        prog="cloudhealth-ingest",
        description="Batch-ingest Synthea FHIR R4 JSON bundles into CloudHealth Pipe.",
    )
    parser.add_argument(
        "--input-dir",
        type=Path,
        default=Path("synthea_output/fhir"),
        help="Directory containing Synthea FHIR R4 JSON files (default: synthea_output/fhir).",
    )
    parser.add_argument(
        "--url",
        type=str,
        default="http://127.0.0.1:8000",
        help="Base URL of running CloudHealth Pipe API (default: http://127.0.0.1:8000).",
    )
    parser.add_argument(
        "--local",
        action="store_true",
        help="Run ingestion directly in-process without requiring a running HTTP server.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Optional max number of patient bundle files to ingest.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for `cloudhealth-ingest`."""
    args = build_parser().parse_args(argv)
    input_dir: Path = args.input_dir
    if not input_dir.exists() or not input_dir.is_dir():
        print(f"Input directory not found: {input_dir}", file=sys.stderr)
        return 1

    target_url = None if args.local else args.url
    mode_label = "in-process" if args.local else f"HTTP -> {args.url}"
    print(f"Starting batch ingestion from '{input_dir}' ({mode_label})...")

    summary = run_batch_ingest(
        input_dir=input_dir,
        api_url=target_url,
        limit=args.limit,
    )

    if summary.files_scanned == 0:
        print("No patient bundle JSON files found.")
        return 1

    rate_bundles = summary.files_ingested / max(summary.elapsed_seconds, 1e-6)
    rate_resources = summary.processed_resources / max(summary.elapsed_seconds, 1e-6)

    print("\n=== Batch Ingestion Summary ===")
    print(f"Files ingested:      {summary.files_ingested} / {summary.files_scanned}")
    print(f"Files failed:        {summary.files_failed}")
    print(f"Resources processed: {summary.processed_resources:,}")
    print(f"  Created / Updated: {summary.created_resources:,} / {summary.updated_resources:,}")
    print(f"Resources skipped:   {summary.skipped_resources:,}")
    print(f"Validation errors:   {summary.validation_errors:,}")
    print(f"Elapsed time:        {summary.elapsed_seconds:.2f}s")
    print(f"Throughput:          {rate_bundles:.1f} bundles/s | {rate_resources:,.0f} resources/s")

    if summary.resource_counts:
        print("\nIngested by resourceType:")
        for rt, count in summary.resource_counts.most_common():
            print(f"  - {rt}: {count:,}")

    if summary.sample_patient_ids:
        print("\nSample patient IDs (try GET /v1/patients/<id>/summary):")
        for pid in summary.sample_patient_ids:
            print(f"  - {pid}")

    return 0 if summary.files_failed == 0 else 2


if __name__ == "__main__":
    raise SystemExit(main())
