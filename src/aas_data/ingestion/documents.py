"""Read local text evidence and reconcile explicit skill statements."""

import re
import unicodedata
from pathlib import Path

MAX_DOCUMENT_BYTES = 128 * 1024
CHUNK_SIZE = 900
SKILL_ALIASES = {
    "Docker": ("container deployment", "container packaging", "container images"),
    "Data Modelling": ("dimensional design", "dimensional grain", "dimensional models"),
}
NEGATION = re.compile(
    r"\b(?:do not|must not|should not|cannot|never|prohibit(?:ed)?|no need (?:for|to)|"
    r"not required|not in scope|not allowed|out of scope|"
    r"exclude[ds]?|without)\b"
)
LINK = re.compile(r"!?\[([^\]\n]*)\]\([^\n)]*\)")
HTML = re.compile(r"<[^>\n]*>")


def read_document(root: Path, relative: str) -> bytes:
    try:
        home = root.resolve()
        path = (home / relative).resolve()
        if not path.is_relative_to(home):
            raise ValueError("DOCUMENT_PATH_OUTSIDE_ROOT")
        with path.open("rb") as handle:
            content = handle.read(MAX_DOCUMENT_BYTES + 1)
    except (OSError, RuntimeError) as error:
        raise ValueError("DOCUMENT_UNREADABLE") from error
    if len(content) > MAX_DOCUMENT_BYTES:
        raise ValueError("DOCUMENT_TOO_LARGE")
    return content


def extract_text(content: bytes) -> str:
    try:
        text = unicodedata.normalize("NFKC", content.decode("utf-8-sig"))
    except UnicodeError as error:
        raise ValueError("MALFORMED_DOCUMENT") from error
    if any(not char.isprintable() and char not in "\n\r\t" for char in text):
        raise ValueError("MALFORMED_DOCUMENT")
    text = HTML.sub("", LINK.sub(r"\1", text))
    lines = [re.sub(r"^\s*(?:#{1,6}\s+|[-*]\s+)", "", line).strip() for line in text.splitlines()]
    result = "\n".join(line for line in lines if line)
    if not result or not any(char.isalnum() for char in result):
        raise ValueError("EMPTY_DOCUMENT")
    return result


def chunks(text: str):
    """Return ordered chunks, keeping short passages and words intact where possible."""
    current = ""
    for word in text.split():
        if len(current) + len(word) + 1 > CHUNK_SIZE and current:
            yield current
            current = ""
        while len(word) > CHUNK_SIZE:
            yield word[:CHUNK_SIZE]
            word = word[CHUNK_SIZE:]
        if word:
            current = f"{current} {word}" if current else word
    if current:
        yield current


def skill_statements(text: str, skills: set[str]) -> dict[str, set[bool]]:
    assertions: dict[str, set[bool]] = {}
    for clause in re.split(r"[.!?;\n]+|\b(?:but|however)\b", text.casefold()):
        for skill in sorted(skills):
            names = (skill, *SKILL_ALIASES.get(skill, ()))
            pattern = r"(?<!\w)(?:" + "|".join(re.escape(name.casefold()) for name in names) + r")(?!\w)"
            if re.search(pattern, clause):
                assertions.setdefault(skill, set()).add(not bool(NEGATION.search(clause)))
    return assertions
