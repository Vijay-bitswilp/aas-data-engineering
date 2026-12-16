"""Load the optional synthetic supplement with the existing batch and release services."""

import json
from base64 import b64decode
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from uuid import uuid4

from aas_data.config import Settings
from aas_data.ingestion.pipeline import ingest_batch
from aas_data.schemas import SyntheticBundle
from aas_data.service import Bootstrap, DataService, ServiceError
from aas_data.storage import canonical_json

BASELINE = "d001"
SUPPLEMENT = "d002"
CUTOFF = datetime.fromisoformat("2027-01-11T09:00:00+05:30")
BATCH_FILE = Path("data/synthetic/d002_supplement.json")


def load_supplement(service: DataService, batch_file: Path = BATCH_FILE) -> dict:
    """Stage a cumulative release while keeping the original release available."""
    with service.lock:
        active = service.release()
        if active.version not in {BASELINE, SUPPLEMENT}:
            raise ValueError("Activate d001 before loading the supplement. This preserves other releases.")
        baseline = service.release(BASELINE)
        if not service.artifacts_ready(baseline):
            raise ValueError("The baseline release must be complete.")
        settings = service.settings
        storage = settings.bronze / "batches" / f"{BASELINE}.json"
        original = json.loads(storage.read_bytes())["payload"]["inputs"][0]
        merged = json.loads(b64decode(original["content_base64"]))
        delta = json.loads(batch_file.read_bytes())
        SyntheticBundle.model_validate(delta)
        if delta["dataset_version"] != SUPPLEMENT or delta["catalogue"] != merged["catalogue"]:
            raise ValueError("The supplement must use d002 and the baseline catalogue reference.")
        baseline_ids = set(service.batch(BASELINE).employee_ids(baseline.cutoff))
        new_ids = {row["employee_id"] for row in delta["employees"]}
        if baseline_ids & new_ids or len(new_ids) != len(delta["employees"]):
            raise ValueError("Supplementary employee identifiers must be unique and new.")
        for category, records in delta.items():
            if isinstance(records, list):
                merged[category].extend(records)
        merged["dataset_version"] = SUPPLEMENT

        correlation = uuid4().hex
        started = monotonic()
        with TemporaryDirectory(dir=settings.data_root, prefix=".supplement-") as temp:
            bundle = Path(temp) / "batch.json"
            bundle.write_bytes(canonical_json(merged))
            result = ingest_batch(
                settings, bundle, service.bootstrap.documents,
                employee_files=(service.bootstrap.malformed,) if service.bootstrap.malformed else (),
                as_of=CUTOFF, correlation_id=correlation,
            )
        service._intake_log(correlation, result, started)
        baseline_quarantine = json.loads(
            (settings.data_root / "quarantine" / f"{BASELINE}.json").read_bytes()
        )["employees"]
        batch = service.batch(SUPPLEMENT)
        retained = set(batch.employee_ids(CUTOFF))
        if (retained != baseline_ids | new_ids
                or result["quarantined_employees"] != baseline_quarantine
                or result["quarantined_records"] != len(baseline_quarantine)):
            raise ValueError("The supplement did not pass all expected quality checks. The active release was preserved.")

        try:
            release = service.release(SUPPLEMENT)
        except ServiceError as error:
            if error.status != 404:
                raise
            release, _ = service.prepare(SUPPLEMENT, CUTOFF, correlation)
            with service.db() as db:
                service._register(db, release, result["quarantined_records"])
            service.log(correlation, "release_activation", "completed",
                        dataset_version=release.version, index_version=release.index_version)
        else:
            service.activate(release.version, correlation)
        return {**result, "index_version": release.index_version, "new_employees": sorted(new_ids)}


def main():
    service = DataService(Settings.from_environment(), Bootstrap.from_environment())
    print(json.dumps(load_supplement(service), sort_keys=True))


if __name__ == "__main__":
    main()
