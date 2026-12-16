"""Release activation, request replay and Data Engineering orchestration."""

import argparse
import hashlib
import json
import os
from base64 import b64decode
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from threading import RLock
from time import monotonic
from uuid import uuid4

from aas_data.availability import EVENT_SQL, time_key
from aas_data.config import Settings
from aas_data.contracts import EmployeeContext, QuarantinedRecord
from aas_data.feature_store import FEATURE_SQL, FeatureStore, SilverBatch
from aas_data.features import RULES_VERSION, EvidenceUnavailable, capacity_week_start
from aas_data.ingestion.pipeline import ingest_batch
from aas_data.ingestion.quality import safe_id
from aas_data.retrieval import VectorIndex, load_model
from aas_data.schemas import SourceMetadata
from aas_data.storage import SQLITE_SCHEMA, canonical_json, connect_operations

SERVICE_SQL = """
CREATE TABLE IF NOT EXISTS releases (
    dataset_version TEXT PRIMARY KEY REFERENCES feature_datasets(dataset_version),
    cutoff TEXT NOT NULL,
    index_version TEXT NOT NULL,
    rules_version TEXT NOT NULL,
    quarantined INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS active_release (
    slot INTEGER PRIMARY KEY CHECK(slot = 1),
    dataset_version TEXT NOT NULL REFERENCES releases(dataset_version)
);
CREATE TABLE IF NOT EXISTS intake_receipts (
    request_key TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, response_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS quarantine_state (
    employee_id TEXT PRIMARY KEY, known_at TEXT NOT NULL, response_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS workflow_audit (
    audit_key TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, correlation_id TEXT NOT NULL,
    event_json TEXT NOT NULL CHECK(json_valid(event_json))
);
"""


def fingerprint(value) -> str:
    return hashlib.sha256(canonical_json(value)).hexdigest()


class ServiceError(Exception):
    def __init__(self, status: int, code: str, message: str, quarantine: dict | None = None):
        self.status, self.code, self.message, self.quarantine = status, code, message, quarantine


@dataclass(frozen=True)
class Release:
    version: str
    cutoff: datetime
    index_version: str


@dataclass(frozen=True)
class Bootstrap:
    bundle: Path
    documents: Path
    malformed: Path | None
    cutoff: datetime

    @classmethod
    def from_environment(cls):
        default_bundle = "data/synthetic/d001.json"
        bundle = os.environ.get("AAS_BOOTSTRAP_BUNDLE", default_bundle)
        malformed = os.environ.get(
            "AAS_BOOTSTRAP_MALFORMED",
            "data/synthetic/employee_malformed.json" if bundle == default_bundle else "",
        )
        cutoff = datetime.fromisoformat(os.environ.get("AAS_BOOTSTRAP_AS_OF", "2027-01-04T09:00:00+05:30"))
        time_key(cutoff)
        return cls(Path(bundle), Path(os.environ.get("AAS_DOCUMENTS", "data/documents")),
                   Path(malformed) if malformed else None, cutoff)


class DataService:
    def __init__(self, settings: Settings, bootstrap: Bootstrap):
        self.settings, self.bootstrap = settings, bootstrap
        self.lock = RLock()
        self.model = None

    @contextmanager
    def db(self):
        with closing(connect_operations(self.settings.sqlite_path)) as connection, connection:
            yield connection

    def log(self, correlation_id, stage, status, started=None, **details):
        folder = self.settings.data_root / "api"
        folder.mkdir(parents=True, exist_ok=True, mode=0o700)
        if folder.stat().st_mode & 0o077:
            raise OSError("API audit directory must be private")
        event = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "correlation_id": correlation_id, "stage": stage, "status": status,
            "latency_ms": round((monotonic() - started) * 1000, 2) if started is not None else 0,
            **details,
        }
        fd = os.open(folder / "audit.jsonl", os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
        with os.fdopen(fd, "ab") as file:
            file.write(canonical_json(event) + b"\n")

    @contextmanager
    def stage(self, correlation_id, name, release):
        started = monotonic()
        fields = {"dataset_version": release.version, "rules_version": RULES_VERSION,
                  "index_version": release.index_version or None}
        try:
            yield
        except Exception:
            self.log(correlation_id, name, "failed", started, **fields)
            raise
        else:
            self.log(correlation_id, name, "completed", started, **fields)

    def batch(self, version):
        return SilverBatch(self.settings, version)

    def _release(self, connection, version=None) -> Release | None:
        if version is None:
            row = connection.execute("""
                SELECT r.dataset_version, r.cutoff, r.index_version
                FROM releases r JOIN active_release a USING(dataset_version)
            """).fetchone()
        else:
            row = connection.execute(
                "SELECT dataset_version, cutoff, index_version FROM releases WHERE dataset_version = ?",
                (version,),
            ).fetchone()
        return Release(row[0], datetime.fromisoformat(row[1]), row[2]) if row else None

    def release(self, version=None) -> Release:
        with self.db() as connection:
            release = self._release(connection, version)
        if release is None:
            if version is not None:
                raise ServiceError(404, "DATASET_NOT_FOUND", "Dataset release not found")
            raise ServiceError(503, "DATA_NOT_READY", "No active dataset is available")
        return release

    def watermark(self, release):
        with self.db() as connection:
            last_event = connection.execute("SELECT max(occurred_at) FROM availability_events").fetchone()[0]
        return max(release.cutoff, datetime.fromisoformat(last_event)) if last_event else release.cutoff

    def artifacts_ready(self, release: Release) -> bool:
        index = self.settings.data_root / "vectors" / release.version / release.index_version
        return self.batch(release.version).database.is_file() and (index / "meta.json").is_file()

    def _index(self, batch):
        if self.model is None:
            self.model = load_model()
        return VectorIndex(batch, self.model)

    def prepare(self, version, cutoff, correlation):
        batch = self.batch(version)
        with self.stage(correlation, "feature_generation", Release(version, cutoff, "")):
            snapshots = FeatureStore(batch).materialize(cutoff)
            if not snapshots:
                raise ServiceError(503, "NO_SERVABLE_CONTEXTS", "Release has no eligible contexts")
        with self.stage(correlation, "vector_indexing", Release(version, cutoff, "")):
            index = self._index(batch).build()
            self.log(correlation, "index_publish", index["status"], dataset_version=version,
                     index_version=index["index_version"], chunks=index["chunks"])
        release = Release(version, cutoff, index["index_version"])
        if not self.artifacts_ready(release):
            raise ServiceError(503, "DATA_NOT_READY", "Release artifacts unavailable")
        return release, snapshots

    def _register(self, db, release, quarantined):
        db.execute("INSERT INTO releases VALUES (?,?,?,?,?) ON CONFLICT DO NOTHING",
                   (release.version, time_key(release.cutoff), release.index_version, RULES_VERSION, quarantined))
        previous = self._release(db, release.version)
        if previous != release:
            raise ServiceError(409, "RELEASE_VERSION_CONFLICT", "Release version already identifies another build")
        self._switch(db, release.version)

    @staticmethod
    def _switch(db, version):
        db.execute("""INSERT INTO active_release VALUES (1,?)
                      ON CONFLICT(slot) DO UPDATE SET dataset_version=excluded.dataset_version""", (version,))

    def start(self):
        self.settings.data_root.mkdir(parents=True, exist_ok=True, mode=0o700)
        if self.settings.data_root.stat().st_mode & 0o077:
            raise OSError("API runtime must be private (chmod 700)")
        corr = uuid4().hex
        with self.lock:
            with self.db() as db:
                db.executescript(SQLITE_SCHEMA + FEATURE_SQL + EVENT_SQL + SERVICE_SQL)
                current = self._release(db)
            if current:
                self._index(self.batch(current.version))
                return
            started = monotonic()
            result = ingest_batch(
                self.settings, self.bootstrap.bundle, self.bootstrap.documents,
                employee_files=(self.bootstrap.malformed,) if self.bootstrap.malformed else (),
                correlation_id=corr,
            )
            self._intake_log(corr, result, started)
            release, _ = self.prepare(result["dataset_version"], self.bootstrap.cutoff, corr)
            with self.db() as db:
                self._register(db, release, result["quarantined_records"])
                for issue in result["quarantined_employees"]:
                    self._save_quarantine(db, issue, release.cutoff)
            self.log(corr, "release_activation", "completed", dataset_version=release.version,
                     index_version=release.index_version, rules_version=RULES_VERSION)

    def activate(self, version, correlation):
        with self.lock, self.db() as db:
            release = self._release(db, version)
            if not release or not self.artifacts_ready(release):
                raise ServiceError(409, "RELEASE_NOT_READY", "Only complete retained releases may be activated")
            self._switch(db, release.version)
        self.log(correlation, "release_activation", "completed", dataset_version=release.version,
                 index_version=release.index_version, rules_version=RULES_VERSION)

    def _intake_log(self, correlation, result, started):
        version = result["dataset_version"]
        self.log(correlation, "ingestion", result["status"], started, dataset_version=version,
                 accepted_records=result["accepted_records"], quarantined_records=result["quarantined_records"])
        self.log(correlation, "quality_validation", "completed", started, dataset_version=version,
                 quarantined_records=result["quarantined_records"])
        if result["quarantined_records"]:
            codes = sorted({issue["code"] for item in result["quarantined_employees"] for issue in item["issues"]})
            self.log(correlation, "quarantine", "completed", started, dataset_version=version,
                     issue_codes=codes, quarantined_records=result["quarantined_records"])

    def _context(self, employee, release, cutoff):
        try:
            return self.batch(release.version).online(employee, cutoff).context
        except EvidenceUnavailable:
            with self.db() as db:
                known = db.execute("SELECT 1 FROM employee_index WHERE employee_id=? AND dataset_version=?",
                                   (employee, release.version)).fetchone()
                quarantined = db.execute(
                    "SELECT response_json FROM quarantine_state WHERE employee_id=? AND known_at<=?",
                    (employee, time_key(cutoff)),
                ).fetchone()
            if quarantined and not known:
                raise ServiceError(409, "QUARANTINED", "Employee input quarantined",
                                   json.loads(quarantined[0])) from None
            raise ServiceError(404, "EMPLOYEE_NOT_AVAILABLE", "Employee evidence unavailable at cutoff") from None

    def context(self, employee, as_of, version, correlation):
        release = self.release(version)
        if not self.artifacts_ready(release):
            raise ServiceError(503, "DATA_NOT_READY", "Release artifacts unavailable")
        with self.stage(correlation, "feature_generation", release):
            return self._context(employee, release, as_of or self.watermark(release))

    def retrieve(self, employee, query, as_of, top_k, correlation):
        release = self.release()
        cutoff = as_of or self.watermark(release)
        if not self.artifacts_ready(release):
            raise ServiceError(503, "INDEX_NOT_READY", "Retrieval artifacts unavailable")
        with self.lock, self.stage(correlation, "vector_retrieval", release):
            batch = self.batch(release.version)
            if employee not in batch.employee_ids(cutoff):
                self._context(employee, release, cutoff)
            try:
                return self._index(batch).retrieve(employee, query, cutoff, top_k)
            except EvidenceUnavailable:
                raise ServiceError(503, "INDEX_NOT_READY", "Retrieval artifacts unavailable") from None

    @staticmethod
    def _save_quarantine(db, issue, cutoff):
        db.execute("""INSERT INTO quarantine_state VALUES (?,?,?)
                      ON CONFLICT(employee_id) DO UPDATE SET
                        known_at=min(quarantine_state.known_at,excluded.known_at),
                        response_json=excluded.response_json""",
                   (issue["employee_id"], time_key(cutoff), json.dumps(issue)))

    def ingest(self, request_id, record, key, correlation) -> dict:
        employee = safe_id(record.get("employee_id"))
        if not employee:
            raise ServiceError(422, "INVALID_EMPLOYEE_ID", "A safe employee_id is required")
        digest = fingerprint(record)
        receipt_key = fingerprint([key, request_id])
        started = monotonic()
        with self.lock:
            with self.db() as db:
                receipt = db.execute("SELECT fingerprint,response_json FROM intake_receipts WHERE request_key=?",
                                     (receipt_key,)).fetchone()
                if receipt:
                    if digest != receipt[0]:
                        raise ServiceError(409, "REQUEST_ID_CONFLICT", "Request identifier already used")
                    self.log(correlation, "ingestion", "replayed", started)
                    return json.loads(receipt[1])
                current = self._release(db)
            version = "d-" + fingerprint([current.version, digest])[:24]
            source_json = self.settings.bronze / "batches" / f"{current.version}.json"
            source = json.loads(source_json.read_bytes())["payload"]
            bundle = json.loads(b64decode(source["inputs"][0]["content_base64"]))
            bundle["employees"] = [e for e in bundle["employees"] if e.get("employee_id") != employee] + [record]
            bundle["dataset_version"] = version
            with TemporaryDirectory(dir=self.settings.data_root, prefix=".intake-") as temp:
                folder = Path(temp)
                for row in source["records"]:
                    if row["category"] != "documents" or not row.get("document_base64"):
                        continue
                    path = PurePosixPath(row["raw"]["path"])
                    if path.is_absolute() or ".." in path.parts:
                        continue
                    target = folder / "documents" / path
                    target.parent.mkdir(parents=True, exist_ok=True)
                    target.write_bytes(b64decode(row["document_base64"]))
                bundle_path = folder / "batch.json"
                bundle_path.write_bytes(canonical_json(bundle))
                result = ingest_batch(self.settings, bundle_path, folder / "documents", correlation_id=correlation)
            self._intake_log(correlation, result, started)
            rejected = next((q for q in result["quarantined_employees"] if q["employee_id"] == employee), None)
            ready = None
            if rejected:
                response = QuarantinedRecord.model_validate(rejected).model_dump(mode="json")
            else:
                metadata = SourceMetadata.model_validate(record["source"])
                cutoff = max(current.cutoff, metadata.observed_at, metadata.effective_at)
                current_ids = set(self.batch(current.version).employee_ids(current.cutoff))
                candidate_ids = set(self.batch(version).employee_ids(cutoff))
                if not (current_ids | {employee}) <= candidate_ids:
                    raise ServiceError(409, "RELEASE_QUALITY_CONFLICT", "Candidate would invalidate existing employees")
                ready, snapshots = self.prepare(version, cutoff, correlation)
                context = next(s.context for s in snapshots if s.context.employee_id == employee)
                response = {"quality_status": "accepted", "employee_id": employee, "issues": [],
                            "feature_version": context.feature_version}
            with self.db() as db:
                if ready:
                    self._register(db, ready, result["quarantined_records"])
                    db.execute("DELETE FROM quarantine_state WHERE employee_id=?", (employee,))
                else:
                    self._save_quarantine(db, response, current.cutoff)
                db.execute("INSERT INTO intake_receipts VALUES (?,?,?)",
                           (receipt_key, digest, json.dumps(response)))
            if ready:
                self.log(correlation, "release_activation", "completed", dataset_version=ready.version,
                         index_version=ready.index_version, rules_version=RULES_VERSION)
            return response

    def availability(self, event, correlation) -> EmployeeContext:
        logical_at = time_key(event.occurred_at)
        overrides = [o.model_dump(mode="json") for o in sorted(event.overrides, key=lambda o: o.week_start)]
        digest = fingerprint({**event.model_dump(mode="json"), "occurred_at": logical_at, "overrides": overrides})
        event_revision = "ev-" + digest[:24]
        with self.lock:
            release = self.release()
            with self.stage(correlation, "availability_event", release), self.db() as db:
                existing = db.execute("SELECT fingerprint,response_json FROM availability_events WHERE event_id=?",
                                      (event.event_id,)).fetchone()
                if existing:
                    if digest != existing[0]:
                        raise ServiceError(409, "EVENT_ID_CONFLICT", "Event identifier already used")
                    self.log(correlation, "availability_replay", "replayed", dataset_version=release.version)
                    return EmployeeContext.model_validate_json(existing[1])
                last = db.execute("SELECT max(occurred_at) FROM availability_events WHERE employee_id=?",
                                  (event.employee_id,)).fetchone()[0]
                if event.occurred_at <= release.cutoff or (last and logical_at <= last):
                    raise ServiceError(409, "STALE_AVAILABILITY_EVENT", "Event is out of logical order")
                context = self._context(event.employee_id, release, event.occurred_at)
                first = capacity_week_start(context.capacity.model_dump(mode="json"), event.occurred_at)
                if any(not (first <= week.week_start < first + timedelta(weeks=12)) for week in event.overrides):
                    raise ServiceError(422, "INVALID_OVERRIDE_WEEK", "Override is outside the 12-week capacity window")
                batch = self.batch(release.version)
                pending = {"source_id": event.event_id, "version": event_revision,
                           "occurred_at": logical_at, "overrides": overrides}
                snapshot = batch.online(event.employee_id, event.occurred_at, pending_event=pending)
                FeatureStore(batch).persist(db, [snapshot])
                db.execute("INSERT INTO availability_events VALUES (?,?,?,?,?,?,?,?)", (
                    event.event_id, event.employee_id, logical_at, time_key(datetime.now(timezone.utc)),
                    digest, event_revision, json.dumps(overrides), snapshot.context.model_dump_json(),
                ))
                self.log(correlation, "feature_snapshot", "completed", dataset_version=release.version,
                         feature_version=snapshot.context.feature_version, event_version=event_revision,
                         rules_version=RULES_VERSION)
                return snapshot.context

    def audit(self, event, key, correlation):
        audit_key = fingerprint([key, event.request_id, event.employee_id, event.stage, event.status])
        payload = event.model_dump(mode="json")
        payload["timestamp"] = time_key(event.timestamp)
        digest = fingerprint(payload)
        redacted = {k: payload[k] for k in ("timestamp", "stage", "status")}
        redacted.update(event_ref=audit_key, version_ref=fingerprint(event.version) if event.version else None,
                        error_ref=fingerprint(event.error_code) if event.error_code else None)
        with self.lock, self.db() as db:
            prior = db.execute("SELECT fingerprint FROM workflow_audit WHERE audit_key=?", (audit_key,)).fetchone()
            if prior and prior[0] != digest:
                raise ServiceError(409, "AUDIT_CONFLICT", "Audit key already used")
            if not prior:
                db.execute("INSERT INTO workflow_audit VALUES (?,?,?,?)",
                           (audit_key, digest, correlation, json.dumps(redacted)))
        self.log(correlation, "workflow_audit", "replayed" if prior else "recorded", **{"workflow_stage": event.stage})
        return {"status": "recorded"}

    def monitor(self):
        release = self.release()
        with self.db() as db:
            history = db.execute("SELECT dataset_version,quarantined FROM releases ORDER BY rowid DESC").fetchall()
            disruptions = db.execute("""
                SELECT count(*) FROM (
                    SELECT employee_id FROM availability_events WHERE occurred_at >= ? AND occurred_at <= ?
                    GROUP BY employee_id HAVING count(*) >= 2
                )
            """, (time_key(self.watermark(release) - timedelta(days=28)),
                  time_key(self.watermark(release)))).fetchone()[0]
        reference = next((item for item in history if item[0] != release.version), None)
        categories = ("job_descriptions", "competency_matrices", "rubric_templates")
        changed = []
        if reference:
            for category in categories:
                comparisons = []
                for version in (release.version, reference[0]):
                    with self.batch(version).connect() as db:
                        comparisons.append(db.execute("""
                            SELECT source_id,source_version,record_sha256 FROM records
                            WHERE category=? ORDER BY source_id,source_version,record_sha256
                        """, (category,)).fetchall())
                if comparisons[0] != comparisons[1]:
                    changed.append(category)
        current_quarantined = next(count for version, count in history if version == release.version)
        quality_issues = 0
        audit = self.settings.data_root / "api" / "audit.jsonl"
        if audit.is_file():
            with audit.open() as log:
                recent = [json.loads(line) for line in log]
            attempts = [item for item in recent if item["stage"] == "quality_validation"][-20:]
            quality_issues = sum(item["quarantined_records"] for item in attempts)
        return {"dataset_version": release.version, "index_version": release.index_version,
                "rules_version": RULES_VERSION, "changed_source_categories": changed,
                "quarantined_records": current_quarantined,
                "recent_quarantined_records": quality_issues,
                "quality_review": quality_issues >= 3,
                "employee_scopes_with_recurring_disruption": disruptions}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    activate = commands.add_parser("activate", help="switch to a complete retained release")
    activate.add_argument("dataset_version")
    commands.add_parser("monitor", help="emit aggregate quality and drift signals")
    args = parser.parse_args()
    service = DataService(Settings.from_environment(), Bootstrap.from_environment())
    if args.command == "activate":
        service.activate(args.dataset_version, uuid4().hex)
    else:
        print(json.dumps(service.monitor(), sort_keys=True))


if __name__ == "__main__":
    main()
