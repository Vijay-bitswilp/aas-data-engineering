"""Deterministic context rules shared by batch and on-demand computation."""

import hashlib
import re
from dataclasses import dataclass
from datetime import date, timedelta, timezone
from graphlib import TopologicalSorter
from zoneinfo import ZoneInfo

from aas_data.contracts import ContextModule, EmployeeContext
from aas_data.ingestion.documents import SKILL_ALIASES
from aas_data.schemas import FeatureDefinition
from aas_data.storage import canonical_json

RULES_VERSION = "rules001"

FEATURE_METADATA = {
    "current_skills": ("object", "employees", "Use the validated competency levels from the employee profile."),
    "required_skills": ("object", "competency_matrices, job_descriptions", "Use the matrix for the exact target role and JD version."),
    "skill_gaps": ("array", "employees, competency_matrices", "max(required − current, 0); emit positive gaps and treat unlisted current skills as zero."),
    "fitment": ("number", "employees, competency_matrices", "Mean of min(current / required, 1) for positive requirements, rounded to four decimals; zero when none exist."),
    "feedback_strengths": ("object", "feedback", "Sum sanitized strength counts by channel; store no raw feedback text."),
    "feedback_severity": ("number", "feedback", "Zero with no improvement items, otherwise min(3, 1 + largest improvement count in an eligible source)."),
    "unsaid_delta": ("array", "documents, document_reconciliation", "Week-1 aligned or supplemental skills with a gap, using an evidenced alias where present; include unscored supplemental skills."),
    "promotion_gap": ("object", "employees, competency_matrices", "Positive target gaps for skills outside the current role's positive requirements; general gaps include existing skills requiring improvement."),
    "stack_delta": ("array", "employees, competency_matrices", "Target technology skills with a positive gap, including known skills needing a higher level."),
    "urgency": ("string", "availability", "High for stack-shift deadlines within 21 calendar days, including overdue deadlines; normal otherwise."),
    "weekly_learning_hours": ("number", "availability", "Baseline weekly hours; capacity overrides carry reductions."),
    "high_workload_windows": ("array", "workload_signals, availability", "Observed nonexpired windows reducing the baseline in the next 12 local Monday-start weeks."),
    "catalogue_prerequisites": ("array", "training_modules, rubric_templates, catalogue", "Modules matching gaps plus their eligible transitive dependencies in stable topological order."),
}
DEFINITIONS = tuple(
    FeatureDefinition(name=name, definition_version=RULES_VERSION, value_type=value_type,
                      description=description)
    for name, (value_type, _, description) in FEATURE_METADATA.items()
)


class EvidenceUnavailable(ValueError):
    """An accepted employee or mandatory evidence is unavailable at the cutoff."""


@dataclass(frozen=True)
class Snapshot:
    context: EmployeeContext
    metadata: dict


def _reference(row: dict) -> dict:
    return {"source_id": row["source_id"], "version": row["source_version"]}


def skill_metrics(current: dict[str, int], required: dict[str, int]) -> tuple[dict[str, int], float]:
    levels = [(skill, current.get(skill, 0), target) for skill, target in sorted(required.items()) if target]
    gaps = {skill: target - actual for skill, actual, target in levels if target > actual}
    score = round(sum(min(actual / target, 1) for _, actual, target in levels) / len(levels), 4) if levels else 0.0
    return gaps, score


def _one(rows, label, required=True):
    if len(rows) > 1:
        raise EvidenceUnavailable(f"Ambiguous {label} at cutoff")
    if not rows and required:
        raise EvidenceUnavailable(f"Missing {label} at cutoff")
    return rows[0] if rows else None


def _monday(day: date) -> date:
    return day - timedelta(days=day.weekday())


def capacity_week_start(availability, as_of):
    today = as_of.astimezone(ZoneInfo(availability["timezone"])).date()
    return _monday(max(today, date.fromisoformat(availability["start_date"])))


def _capacity(availability, signals, as_of, events):
    today = as_of.astimezone(ZoneInfo(availability["timezone"])).date()
    first = max(today, date.fromisoformat(availability["start_date"]))
    week = capacity_week_start(availability, as_of)
    weeks = [week + timedelta(weeks=offset) for offset in range(12)]
    baseline = availability["default_hours_per_week"]
    hours = {}
    windows = []
    used = []
    for row in signals:
        signal = row["data"]
        start, end = map(date.fromisoformat, (signal["starts_on"], signal["ends_on"]))
        cap = signal["available_learning_hours"]
        overlapping = [w for w in weeks if end >= first and end >= w and start <= w + timedelta(days=6)]
        if cap >= baseline or not overlapping:
            continue
        for w in overlapping:
            hours[w] = min(hours.get(w, baseline), cap)
        windows.append({**_reference(row), **{k: signal[k] for k in (
            "kind", "starts_on", "ends_on", "available_learning_hours",
        )}})
        used.append(row)
    replacements = {}
    for event in events:
        for override in event["overrides"]:
            day = date.fromisoformat(override["week_start"])
            if day in weeks:
                replacements[day] = (override["hours"], event)
    for day, (value, _) in replacements.items():
        if value == baseline:
            hours.pop(day, None)
        else:
            hours[day] = value
    refs = {event["source_id"]: event for _, event in replacements.values()}
    overrides = [{"week_start": w.isoformat(), "hours": h} for w, h in sorted(hours.items())]
    return {**{k: availability[k] for k in ("timezone", "start_date", "deadline", "default_hours_per_week")},
            "overrides": overrides}, windows, used, list(refs.values())


def _catalogue(records, gaps):
    catalogue = _one(records["catalogue"], "catalogue")
    rubrics = {(r["data"]["rubric_template_id"], r["source_version"]): r for r in records["rubric_templates"]}
    modules = {
        r["data"]["module_id"]: r for r in records["training_modules"]
        if r["data"]["catalogue_version"] == catalogue["source_version"]
        and (r["data"]["rubric_template_id"], r["data"]["rubric_template_version"]) in rubrics
    }
    while True:
        unavailable = {mid for mid, row in modules.items() if set(row["data"]["prerequisites"]) - modules.keys()}
        if not unavailable:
            break
        for mid in unavailable:
            del modules[mid]
    selected = {mid for mid, row in modules.items() if set(row["data"]["skills"]).intersection(gaps)}
    pending = sorted(selected)
    while pending:
        for dependency in modules[pending.pop()]["data"]["prerequisites"]:
            if dependency not in selected:
                selected.add(dependency)
                pending.append(dependency)
    graph = {mid: sorted(modules[mid]["data"]["prerequisites"]) for mid in sorted(selected)}
    ordered, lineage = [], [catalogue]
    for mid in TopologicalSorter(graph).static_order():
        row = modules[mid]
        ordered.append({key: row["data"][key] for key in ContextModule.model_fields})
        lineage.extend((row, rubrics[(row["data"]["rubric_template_id"], row["data"]["rubric_template_version"])]))
    return catalogue, ordered, lineage


def _week_one(documents, reconciliations, texts, gaps, jd, matrix):
    references = {(r["source_id"], r["source_version"]): r for r in documents
                  if r["data"]["kind"] == "week_1_expectations"}
    result, used = set(), []
    for row in reconciliations:
        key = (row["source_id"], row["source_version"])
        skill = row["skill"]
        if (key not in references or not skill or row["status"] not in {"aligned", "supplemental"}
                or (row["role_source_id"], row["role_version"]) != (jd["source_id"], jd["source_version"])
                or (row["matrix_source_id"], row["matrix_version"]) != (matrix["source_id"], matrix["source_version"])
                or (skill not in gaps and row["status"] != "supplemental")):
            continue
        text = texts.get(key, "").casefold()
        label = next((alias for alias in SKILL_ALIASES.get(skill, ())
                      if re.search(rf"(?<!\w){re.escape(alias.casefold())}(?!\w)", text)), skill)
        result.add(label)
        used.append(references[key])
    return sorted(result), used


def transform(dataset, as_of, records, reconciliations, texts, events=()) -> Snapshot:
    employee = _one(records["employees"], "employee")
    data = employee["data"]
    scenario = data["scenario"]
    jd = _one([r for r in records["job_descriptions"] if r["source_version"] == data["role_version"]
               and r["data"]["role_id"] == data["role_id"]], "target JD")

    def matrix_for(role_id, role_version):
        return _one([r for r in records["competency_matrices"] if r["data"]["role_id"] == role_id
                     and r["data"]["role_version"] == role_version], "competency matrix")

    matrix = matrix_for(data["role_id"], data["role_version"])
    required, current = matrix["data"]["required_skills"], data["current_skills"]
    gaps, fitment = skill_metrics(current, required)
    baseline = _one(records["availability"], "baseline availability")
    capacity, windows, workload, event_refs = _capacity(
        baseline["data"], records["workload_signals"], as_of, events
    )
    catalogue, modules, module_lineage = _catalogue(records, gaps)
    used = [employee, jd, matrix, baseline, *module_lineage, *workload]
    strengths, maximum_improvements = {}, 0
    for row in records["feedback"]:
        feedback = row["data"]
        channel = feedback["channel"]
        strengths[channel] = strengths.get(channel, 0) + feedback["positive_count"]
        maximum_improvements = max(maximum_improvements, feedback["improvement_count"])
        used.append(row)
    severity = min(3, 1 + maximum_improvements) if maximum_improvements else 0

    promo_gap = None
    unsaid = []
    document_sources = []
    if scenario == "onboarding":
        unsaid, evidence = _week_one(records["documents"], reconciliations, texts, gaps, jd, matrix)
        used.extend(evidence)
    elif scenario == "promotion":
        current_matrix = matrix_for(data["current_role_id"], data["current_role_version"])
        promo_gap = {skill: gap for skill, gap in gaps.items()
                     if not current_matrix["data"]["required_skills"].get(skill, 0)}
        used.append(current_matrix)
        document_sources = [r for r in records["documents"] if r["data"]["kind"] == "project_delivery"]
    else:
        document_sources = [r for r in records["documents"] if r["data"]["kind"] == "poc_brief"]

    local_as_of = as_of.astimezone(ZoneInfo(capacity["timezone"]))
    deadline = capacity["deadline"]
    urgent = scenario == "stack_shift" and deadline and (
        date.fromisoformat(deadline) - local_as_of.date()
    ).days <= 21
    used.extend(document_sources)
    provenance = {
        (r["category"], r["source_id"], r["source_version"]): {
            **_reference(r), "category": r["category"], "effective_at": r["effective_at"].astimezone(timezone.utc).isoformat(),
            "observed_at": r["observed_at"].astimezone(timezone.utc).isoformat(), "record_sha256": r["record_sha256"],
        } for r in used
    }
    metadata = {
        "calculation_version": RULES_VERSION,
        "feedback_strengths": strengths,
        "high_workload_windows": windows,
        "catalogue_prerequisites": [m["module_id"] for m in modules],
        "provenance": [provenance[key] for key in sorted(provenance)],
    }
    if event_refs:
        metadata["availability_events"] = [
            {"source_id": r["source_id"], "version": r["version"],
             "effective_at": r["occurred_at"], "observed_at": r["occurred_at"]}
            for r in event_refs
        ]
    context = {
        "schema_version": "1.0", "employee_id": data["employee_id"], "scenario": scenario,
        "as_of": local_as_of.isoformat(), "quality_status": "accepted", "dataset_version": dataset,
        "role_version": jd["source_version"], "catalogue_version": catalogue["source_version"],
        "features": {
            "current_skills": current, "required_skills": required,
            "skill_gaps": [{"skill": skill, "gap": gap} for skill, gap in gaps.items()],
            "fitment": fitment, "feedback_severity": severity, "unsaid_delta": unsaid,
            "promotion_gap": promo_gap, "stack_delta": list(gaps) if scenario == "stack_shift" else [],
            "urgency": "high" if urgent else "normal", "weekly_learning_hours": capacity["default_hours_per_week"],
        },
        "capacity": capacity, "catalogue": modules,
        "sources": list({(r["source_id"], r["source_version"]): _reference(r)
                         for r in [jd, catalogue, *document_sources, *workload]}.values()) + [
                             {"source_id": r["source_id"], "version": r["version"]} for r in event_refs
                         ],
    }
    version = hashlib.sha256(canonical_json({"context": context, "metadata": metadata})).hexdigest()[:24]
    return Snapshot(EmployeeContext.model_validate({**context, "feature_version": f"f-{version}"}), metadata)
