"""Deterministic scrubbing for the synthetic inputs and their retrieval text."""

import re

MASK = "[REDACTED]"
PATTERNS = (
    re.compile(
        r"(?im)^[ \t]*(?:full name|employee name|candidate name|name|address|date of birth|"
        r"dob|private|confidential|medical|salary|personal email|personal phone)"
        r"[ \t]*:[^\r\n]*"
    ),
    re.compile(r"(?i)\b[A-Z0-9._%+\-]+@[A-Z0-9.\-]+\.[A-Z]{2,}\b"),
    re.compile(r"(?i)\b(?:aadhaar|pan|passport|account number|bank account)\s*[:#]\s*[A-Z0-9 -]+"),
    re.compile(r"(?i)\b[A-Z]{5}\d{4}[A-Z]\b"),
    re.compile(r"(?<!\w)\d{4}[ -]\d{4}[ -]\d{4}(?!\w)"),
    re.compile(r"(?<!\w)(?:\+\d{1,3}[ .-]?)?(?:\(\d{2,4}\)[ .-]?)?(?:\d[ .-]?){9,14}\d(?!\w)"),
)


def mask_text(text: str) -> str:
    for pattern in PATTERNS:
        text = pattern.sub(MASK, text)
    return text


def mask_values(value):
    """Scrub free text and dynamic labels, leaving ordinary typed values intact."""
    if isinstance(value, str):
        return mask_text(value)
    if isinstance(value, list):
        return [mask_values(child) for child in value]
    if isinstance(value, dict):
        return {
            key: mask_values(child)
            for key, child in value.items()
            if mask_text(key) == key
        }
    return value
