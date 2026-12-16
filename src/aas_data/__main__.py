"""Commands for local ingestion, feature calculation and retrieval."""

import argparse
import json
from datetime import datetime
from pathlib import Path

from aas_data.config import Settings
from aas_data.feature_store import FeatureStore, SilverBatch
from aas_data.features import EvidenceUnavailable
from aas_data.foundation import smoke_check
from aas_data.ingestion.pipeline import IngestionError, ingest_batch


def _feature_command(args, settings):
    batch = SilverBatch(settings, args.dataset_version)
    if args.command == "features":
        snapshots = FeatureStore(batch).materialize(args.as_of)
        return {"contexts": [snapshot.context.model_dump(mode="json") for snapshot in snapshots]}
    if args.command == "context":
        snapshot = (
            FeatureStore(batch).get(args.employee_id, args.as_of) if args.stored
            else batch.online(args.employee_id, args.as_of)
        )
        if snapshot is None:
            raise EvidenceUnavailable("Stored context not found at cutoff")
        return snapshot.context.model_dump(mode="json")

    from aas_data.retrieval import VectorIndex, load_model

    index = VectorIndex(batch, load_model())
    if args.command == "index":
        return index.build()
    return index.retrieve(args.employee_id, args.query, args.as_of, args.top_k).model_dump(mode="json")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    smoke = commands.add_parser("smoke", help="build local stores from the synthetic fixtures")
    smoke.add_argument("--fixtures", type=Path, default=Path("data/synthetic"))
    ingest = commands.add_parser("ingest", help="validate and publish one local input batch")
    ingest.add_argument("--bundle", type=Path)
    ingest.add_argument("--documents", type=Path, default=Path("data/documents"))
    ingest.add_argument("--employee", action="append", type=Path, default=[])
    ingest.add_argument("--dataset-version")
    ingest.add_argument("--as-of", type=datetime.fromisoformat)
    ingest.add_argument("--corrects")

    features = commands.add_parser("features", help="materialize snapshots from accepted DuckDB records")
    context = commands.add_parser("context", help="compute or read a point-in-time context")
    index = commands.add_parser("index", help="embed approved chunks and publish a local Qdrant index")
    retrieve = commands.add_parser("retrieve", help="search local Qdrant with employee and time filters")
    for command in (features, context, index, retrieve):
        command.add_argument("--dataset-version", default="d001")
    for command in (features, context, retrieve):
        command.add_argument("--as-of", type=datetime.fromisoformat, required=True)
    for command in (context, retrieve):
        command.add_argument("--employee-id", required=True)
    context.add_argument("--stored", action="store_true")
    retrieve.add_argument("--query", required=True)
    retrieve.add_argument("--top-k", type=int, default=5)

    args = parser.parse_args()
    settings = Settings.from_environment()
    try:
        if args.command == "smoke":
            result = smoke_check(settings, args.fixtures)
        elif args.command == "ingest":
            bundle = args.bundle or Path("data/synthetic/d001.json")
            employees = args.employee or ([] if args.bundle else [Path("data/synthetic/employee_malformed.json")])
            result = ingest_batch(
                settings, bundle, args.documents, employee_files=employees,
                dataset_version=args.dataset_version, as_of=args.as_of, corrects=args.corrects,
            )
        else:
            result = _feature_command(args, settings)
    except (IngestionError, ValueError, OSError, ImportError) as error:
        if isinstance(error, IngestionError):
            code = str(error)
        elif isinstance(error, EvidenceUnavailable):
            code = "EVIDENCE_UNAVAILABLE"
        elif isinstance(error, ImportError):
            code = "DEPENDENCY_UNAVAILABLE"
        elif isinstance(error, OSError):
            code = "LOCAL_ARTIFACT_UNAVAILABLE"
        else:
            code = "INVALID_OPERATION"
        print(json.dumps({"status": "failed", "error_code": code}))
        raise SystemExit(1) from None
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
