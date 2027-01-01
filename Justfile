environment := ""
stage := if environment == "" { "production" } else { environment }

setup:
    bun install --frozen-lockfile
    uv sync --frozen
    bun x tsr generate

start:
    bun x alchemy dev

check:
    bun lint --fix && bun fmt && bun check --no-script
    uv run ruff check --fix && uv run ruff format && uv run ty check

test:
    bun test
    uv run --locked python -m unittest discover -s tests

secure:
    uv run --script scripts/security.py

plan *args:
    bun x alchemy plan --stage {{ quote(stage) }} {{ args }}

drift *args: setup
    bun x alchemy drift --stage {{ quote(stage) }} --no-input {{ args }}

deploy *args: setup
    bun x alchemy deploy --stage {{ quote(stage) }} {{ args }}

destroy *args:
    uv run --script scripts/infrastructure.py destroy --stage {{ quote(environment) }} {{ args }}
