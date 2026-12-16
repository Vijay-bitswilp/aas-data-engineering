"""Verify the demo over HTTP and optionally export real n8n message bodies."""

import argparse
import json
import os
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

CUT = "2027-01-04T09:00:00+05:30"
EVENT = "2027-01-08T10:00:00+05:30"
CASES = {
    "EMP001": ("How should I deploy and verify the API container before the handoff?", "DOC001", 1.5),
    "EMP002": ("What did the returns feed delivery review say about dimensional design and mentoring?", "DOC005", 0),
    "EMP003": ("How can I correlate traces across Kubernetes services?", "DOC004", 2.5),
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8000/api/v1")
    parser.add_argument("--export", type=Path)
    parser.add_argument("--replay-only", action="store_true", help="run after restart on the same runtime")
    args = parser.parse_args()
    operator = os.environ["AAS_VERIFY_OPERATOR_TOKEN"]
    app = os.environ["AAS_VERIFY_APP_TOKEN"]
    fixtures = Path(__file__).resolve().parents[2] / "data" / "synthetic"
    batch = json.loads((fixtures / "d001.json").read_bytes())

    def request(path, payload=None, token=app, status=200):
        headers = {"ngrok-skip-browser-warning": "true"}
        if payload is not None:
            headers["Content-Type"] = "application/json"
        if token:
            headers["Authorization"] = f"Bearer {token}"
        data = json.dumps(payload).encode() if payload is not None else None
        resource = Request(args.url.rstrip("/") + path, headers=headers, data=data)
        try:
            result = urlopen(resource, timeout=60)
        except HTTPError as error:
            result = error
        with result:
            assert result.status == status, (path, result.status, status)
            assert result.headers.get("X-Request-ID")
            return json.load(result)

    def save(name, value):
        if args.export:
            args.export.mkdir(parents=True, exist_ok=True)
            (args.export / f"{name}.json").write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")

    assert request("/health", token=None) == {"status": "ok"}
    save("error_unauthenticated", request("/employees/EMP001/context", token=None, status=401))
    save("error_out_of_scope", request("/employees/EMP004/context", status=403))
    malformed = {"record": json.loads((fixtures / "employee_malformed.json").read_bytes()),
                 "request_id": "DEMO-INTAKE-004"}
    save("ingest_EMP004_request", malformed)
    quarantined = request("/ingest", malformed, operator)
    assert quarantined["issues"] == [{"code": "MISSING_JD_VERSION", "field": "role_version"}]
    save("ingest_EMP004_response", quarantined)
    assert request("/employees/EMP004/context", token=operator, status=409) == quarantined

    for employee in batch["employees"]:
        identifier = employee["employee_id"]
        body = {"record": employee, "request_id": f"DEMO-INTAKE-{identifier}"}
        result = request("/ingest", body, operator)
        assert result["quality_status"] == "accepted" and result["employee_id"] == identifier
        assert request("/ingest", body, operator) == result
        save(f"ingest_{identifier}_request", body)
        save(f"ingest_{identifier}_response", result)

    for identifier, (query, first_source, hours) in CASES.items():
        baseline_path = f"/employees/{identifier}/context?as_of=2027-01-04T09:00:00%2B05:30"
        before = request(baseline_path)
        save(f"context_{identifier}", before)
        body = {"employee_id": identifier, "query": query, "top_k": 2, "as_of": CUT}
        result = request("/retrieve", body)
        assert result["documents"][0]["source_id"] == first_source, (identifier, [doc["source_id"] for doc in result["documents"]])
        save(f"retrieve_{identifier}_request", body)
        save(f"retrieve_{identifier}_response", result)
        body = {"event_id": f"DEMO-EVENT-{identifier}", "employee_id": identifier,
                "reason": "release_crunch", "occurred_at": EVENT,
                "overrides": [{"week_start": "2027-01-11", "hours": hours}]}
        if args.replay_only:
            assert request(f"/employees/{identifier}/context")["capacity"]["overrides"][0] == body["overrides"][0]
        updated = request("/availability/events", body)
        assert updated["feature_version"] != before["feature_version"]
        assert updated["features"] == before["features"]
        assert updated["capacity"]["overrides"][0] == body["overrides"][0]
        assert request("/availability/events", body) == updated
        assert request(baseline_path) == before
        save(f"availability_{identifier}_request", body)
        save(f"availability_{identifier}_response", updated)

    audited = {"request_id": "DEMO-AUDIT-001", "employee_id": "EMP001", "stage": "workflow",
               "status": "completed", "timestamp": EVENT, "error_code": None, "version": "demo-v1"}
    saved = request("/audit", audited)
    assert saved == {"status": "recorded"} and request("/audit", audited) == saved
    save("audit_request", audited)
    save("audit_response", saved)
    print("HTTP verified: three ingests and contexts, quarantine, three semantic queries, "
          "three capacity changes and replays, historical contexts, authorization, and audit.")


if __name__ == "__main__":
    main()
