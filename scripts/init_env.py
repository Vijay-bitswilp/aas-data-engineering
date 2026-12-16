"""Create local Compose settings and random API tokens on first setup."""

import json
import os
from pathlib import Path
from secrets import token_urlsafe

ROOT = Path(__file__).resolve().parents[1]


def main():
    path = ROOT / ".env"
    operator = {"role": "operator", "token": token_urlsafe(32)}
    application = {
        "role": "application", "token": token_urlsafe(32),
        "employees": ["EMP001", "EMP002", "EMP003"],
    }
    keys = json.dumps({"intake": operator, "n8n": application})
    template = (ROOT / ".env.example").read_text(encoding="utf-8")
    contents = template.replace("AAS_API_KEYS_JSON={}", f"AAS_API_KEYS_JSON='{keys}'", 1)
    try:
        descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        print(".env already exists. Use the credentials configured there.")
        return
    with os.fdopen(descriptor, "w", encoding="utf-8") as output:
        output.write(contents)
    print("Created .env with intake and scoped n8n API credentials.")


if __name__ == "__main__":
    main()
