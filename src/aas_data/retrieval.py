"""CPU Sentence Transformers and persistent local Qdrant retrieval."""

import hashlib
import os
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import NAMESPACE_URL, uuid5

from qdrant_client import QdrantClient, models
from sentence_transformers import SentenceTransformer

from aas_data.contracts import RetrievalResponse
from aas_data.feature_store import SilverBatch, cutoff_utc
from aas_data.features import EvidenceUnavailable
from aas_data.ingestion.privacy import mask_text
from aas_data.model_cache import MODEL_ID, MODEL_REVISION
from aas_data.storage import canonical_json

INDEX_RULES_VERSION = "vector001"
DIMENSION = 384
COLLECTION = "documents"


def load_model() -> SentenceTransformer:
    return SentenceTransformer(
        MODEL_ID, revision=MODEL_REVISION, device="cpu", local_files_only=True,
        trust_remote_code=False, model_kwargs={"use_safetensors": True},
    )


def _point_id(version: str, chunk_id: str) -> str:
    return str(uuid5(NAMESPACE_URL, f"aas/{version}/{chunk_id}"))


def _match(key: str, value: str) -> models.FieldCondition:
    return models.FieldCondition(key=key, match=models.MatchValue(value=value))


@dataclass(frozen=True)
class VectorIndex:
    batch: SilverBatch
    model: SentenceTransformer

    def _corpus(self) -> tuple[str, list[dict]]:
        payloads = [
            {
                **{key: row[key] for key in (
                    "source_id", "source_version", "employee_id", "visibility", "type",
                    "chunk_id", "dataset_version", "text", "document_sha256",
                )},
                "effective_at": cutoff_utc(row["effective_at"]).isoformat(),
                "observed_at": cutoff_utc(row["observed_at"]).isoformat(),
            }
            for row in self.batch.approved_chunks()
            if row["text"].strip() and mask_text(row["text"]) == row["text"]
        ]
        if len({p["chunk_id"] for p in payloads}) != len(payloads):
            raise ValueError("Approved corpus has duplicate chunk identifiers")
        digest = hashlib.sha256(canonical_json([
            INDEX_RULES_VERSION, self.batch.version, MODEL_ID, MODEL_REVISION, payloads,
        ])).hexdigest()[:24]
        return f"idx-{digest}", payloads

    def _path(self, version: str) -> Path:
        return self.batch.settings.data_root / "vectors" / self.batch.version / version

    def build(self) -> dict:
        version, payloads = self._corpus()
        target = self._path(version)
        if target.is_dir():
            with closing(QdrantClient(path=str(target))) as db:
                count = db.count(COLLECTION, exact=True).count
                if count != len(payloads):
                    raise ValueError("Qdrant index count disagrees with approved corpus")
            return {"index_version": version, "chunks": count, "status": "replayed"}
        target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with TemporaryDirectory(dir=target.parent, prefix=".index-") as temporary:
            with closing(QdrantClient(path=temporary)) as db:
                db.create_collection(COLLECTION, vectors_config=models.VectorParams(
                    size=DIMENSION, distance=models.Distance.COSINE,
                ))
                if payloads:
                    embeddings = self.model.encode(
                        [p["text"] for p in payloads], normalize_embeddings=True,
                        show_progress_bar=False, batch_size=16,
                    )
                    db.upsert(COLLECTION, points=[
                        models.PointStruct(
                            id=_point_id(version, p["chunk_id"]), vector=vector.tolist(),
                            payload={**p, "index_version": version, "model_revision": MODEL_REVISION},
                        )
                        for p, vector in zip(payloads, embeddings, strict=True)
                    ])
            try:
                os.rename(temporary, target)
            except OSError:
                if not target.is_dir():
                    raise
                with closing(QdrantClient(path=str(target))) as db:
                    if db.count(COLLECTION, exact=True).count != len(payloads):
                        raise ValueError("Qdrant index count disagrees with approved corpus") from None
                return {"index_version": version, "chunks": len(payloads), "status": "replayed"}
        return {"index_version": version, "chunks": len(payloads), "status": "indexed"}

    def retrieve(self, employee_id: str, query: str, as_of: datetime, top_k: int = 5) -> RetrievalResponse:
        cutoff = cutoff_utc(as_of)
        if not query.strip() or len(query) > 1000 or not 1 <= top_k <= 20:
            raise ValueError("Provide a nonempty query up to 1000 characters and top_k from 1 to 20")
        if employee_id not in self.batch.employee_ids(cutoff):
            raise EvidenceUnavailable("Accepted employee not found at cutoff")
        version, payloads = self._corpus()
        path = self._path(version)
        if not path.is_dir():
            raise EvidenceUnavailable("Embeddings index not found for this dataset")
        latest = {}
        for p in payloads:
            dates = tuple(datetime.fromisoformat(p[field]) for field in ("effective_at", "observed_at"))
            if max(dates) <= cutoff:
                key = (*dates, p["source_version"])
                latest[p["source_id"]] = max(latest.get(p["source_id"], key), key)

        permitted = [
            _point_id(version, p["chunk_id"]) for p in payloads
            if p["source_id"] in latest and (
                datetime.fromisoformat(p["effective_at"]), datetime.fromisoformat(p["observed_at"]),
                p["source_version"],
            ) == latest[p["source_id"]]
            and (p["visibility"] == "shared" or p["employee_id"] == employee_id)
        ]
        if not permitted:
            return RetrievalResponse(documents=[])
        filter_ = models.Filter(must=[
            _match("index_version", version),
            models.HasIdCondition(has_id=permitted),
            models.FieldCondition(key="effective_at", range=models.DatetimeRange(lte=cutoff)),
            models.FieldCondition(key="observed_at", range=models.DatetimeRange(lte=cutoff)),
            models.Filter(should=[
                _match("visibility", "shared"),
                models.Filter(must=[_match("visibility", "employee"), _match("employee_id", employee_id)]),
            ]),
        ])
        encoded = self.model.encode(mask_text(query), normalize_embeddings=True, show_progress_bar=False)
        with closing(QdrantClient(path=str(path))) as db:
            points = db.query_points(
                COLLECTION, query=encoded.tolist(), query_filter=filter_, with_payload=True,
                limit=len(permitted),
            ).points
        ordered = sorted(points, key=lambda p: (-p.score, p.payload["chunk_id"]))
        return RetrievalResponse(documents=[
            {"source_id": p.payload["source_id"], "text": p.payload["text"],
             "version": p.payload["source_version"], "type": p.payload["type"]}
            for p in ordered[:top_k]
        ])
