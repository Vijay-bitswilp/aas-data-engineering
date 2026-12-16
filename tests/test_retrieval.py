"""Persistent real-model Qdrant integration tests."""

from contextlib import closing
from datetime import datetime

import duckdb
import pytest

from aas_data.contracts import RetrievalResponse
from aas_data.features import EvidenceUnavailable

AS_OF = datetime.fromisoformat("2027-01-04T09:00:00+05:30")


@pytest.fixture(scope="module")
def vector_model():
    pytest.importorskip("qdrant_client")
    pytest.importorskip("sentence_transformers")
    from huggingface_hub import try_to_load_from_cache

    from aas_data.retrieval import MODEL_ID, MODEL_REVISION, load_model

    cached = try_to_load_from_cache(MODEL_ID, "model.safetensors", revision=MODEL_REVISION)
    if not isinstance(cached, str):
        pytest.skip("download the pinned MiniLM model to run vector integration tests")
    return load_model()


def test_real_index_semantics_scope_provenance_and_persisted_replay(feature_batch, vector_model, project_root):
    from qdrant_client import QdrantClient

    from aas_data.retrieval import COLLECTION, DIMENSION, MODEL_REVISION, VectorIndex

    index = VectorIndex(feature_batch, vector_model)
    built = index.build()
    assert built["status"] == "indexed"
    assert built["chunks"] == 5
    assert index.build() == {**built, "status": "replayed"}
    q = "How can I correlate traces between Kubernetes workloads?"
    stack = index.retrieve("EMP003", q, AS_OF, 2)
    assert stack.documents[0].source_id == "DOC004"
    assert stack.documents[0].type == "poc_brief"
    assert {doc.source_id for doc in stack.documents} == {"DOC003", "DOC004"}
    assert RetrievalResponse.model_validate_json(stack.model_dump_json()) == stack
    for employee, allowed in (("EMP001", {"DOC001", "DOC002"}), ("EMP002", {"DOC002", "DOC005"})):
        docs = index.retrieve(employee, q, AS_OF)
        assert {doc.source_id for doc in docs.documents} == allowed
    queries = {
        "EMP001": "How should I deploy and verify the API container before the handoff?",
        "EMP002": "What did the returns feed delivery review say about dimensional design and mentoring?",
        "EMP003": "How can I correlate traces across Kubernetes services?",
    }
    for employee, query in queries.items():
        sample = project_root / "samples" / "phase3" / f"retrieve_{employee}.json"
        assert RetrievalResponse.model_validate_json(sample.read_bytes()) == index.retrieve(
            employee, query, AS_OF, 2
        )
    with pytest.raises(EvidenceUnavailable, match="Accepted employee"):
        index.retrieve("EMP004", q, AS_OF)
    with pytest.raises(ValueError, match="top_k"):
        index.retrieve("EMP001", q, AS_OF, 0)

    with closing(QdrantClient(path=str(index._path(built["index_version"])))) as client:
        points, _ = client.scroll(COLLECTION, limit=10, with_vectors=True, with_payload=True)
    assert len(points) == 5
    for point in points:
        assert len(point.vector) == DIMENSION
        p = point.payload
        assert {
            "source_id", "source_version", "effective_at", "observed_at", "employee_id",
            "visibility", "type", "chunk_id", "index_version", "document_sha256",
        } <= p.keys()
        assert p["index_version"] == built["index_version"]
        assert p["model_revision"] == MODEL_REVISION
        assert p["employee_id"] != "EMP004"


def _add_document(db, source, version, old, effective, observed, text):
    db.execute("""
        INSERT INTO records
        SELECT dataset_version, ?, ?, ?::TIMESTAMPTZ, ?::TIMESTAMPTZ, ingested_at,
               record_sha256, category, employee_id, visibility, data_json
        FROM records WHERE source_id = ? AND source_version = 'doc004' AND category = 'documents'
    """, [source, version, effective, observed, old])
    db.execute("""
        INSERT INTO document_chunks
        SELECT dataset_version, ?, ?, ?::TIMESTAMPTZ, ?::TIMESTAMPTZ, ingested_at,
               record_sha256, ?, employee_id, visibility, type, ?, document_sha256
        FROM document_chunks WHERE source_id = ? AND source_version = 'doc004'
    """, [source, version, effective, observed, f"{source}:{version}:1", text, old])


def test_qdrant_filters_future_and_late_evidence_and_drops_unapproved_or_pii(feature_batch, vector_model):
    from aas_data.retrieval import VectorIndex

    past = "2027-01-03T09:00:00+05:30"
    future = "2027-02-01T09:00:00+05:30"
    later = datetime.fromisoformat("2027-02-05T12:00:00+05:30")
    pii = "synthetic.person@example.test"
    with duckdb.connect(str(feature_batch.database)) as db:
        _add_document(db, "DOC004", "rev002", "DOC004", "2027-01-04T08:00:00+05:30",
                      future, "Revised Kubernetes guidance after the checkpoint.")
        _add_document(db, "FUTDOC", "future01", "DOC004", future, past,
                      "Future effective Kubernetes assignment evidence.")
        _add_document(db, "PIIDOC", "pii001", "DOC004", past, past, f"Contact {pii}")
        db.execute("""
            INSERT INTO document_chunks
            SELECT dataset_version, 'REJECTED', source_version, effective_at, observed_at, ingested_at,
                   record_sha256, 'REJECTED:1', 'EMP004', visibility, type,
                   'Quarantined document probe', document_sha256
            FROM document_chunks WHERE source_id = 'DOC004' AND source_version = 'doc004'
        """)
    index = VectorIndex(feature_batch, vector_model)
    assert index.build()["chunks"] == 7
    early = index.retrieve("EMP003", "Kubernetes", AS_OF)
    assert {(d.source_id, d.version) for d in early.documents} == {
        ("DOC002", "doc002"), ("DOC003", "doc003"), ("DOC004", "doc004"),
    }
    docs = index.retrieve("EMP003", "Kubernetes", later)
    ids = {(d.source_id, d.version) for d in docs.documents}
    assert {("DOC004", "rev002"), ("FUTDOC", "future01")} <= ids
    assert ("DOC004", "doc004") not in ids
    assert "REJECTED" not in docs.model_dump_json()
    assert pii not in docs.model_dump_json()
