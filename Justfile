set dotenv-load
set dotenv-filename := dotenv_file
set dotenv-override

environment := ""
dotenv_file := if environment == "" { ".env" } else { ".env." + environment }
stage := if environment == "" { "production" } else { environment }

setup: install

install:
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
    #!/usr/bin/env bash
    set -uo pipefail
    status=0
    docker run --rm \
        --volume "$(git rev-parse --path-format=absolute --git-common-dir):/repo/.git:ro" \
        --volume "$PWD/.gitleaksignore:/repo/.gitleaksignore:ro" \
        --volume "$PWD/.gitleaks.toml:/repo/.gitleaks.toml:ro" \
        ghcr.io/gitleaks/gitleaks:v8.30.1 git /repo --log-opts "--full-history $(git rev-parse HEAD)" \
        --config /repo/.gitleaks.toml --gitleaks-ignore-path /repo --no-banner --redact --verbose || status=1
    bun audit --prod --audit-level=high || status=1
    uvx zizmor@1.33.1 --min-severity high .github || status=1
    uvx semgrep@1.189.0 scan --metrics off --error --quiet \
        --config p/typescript --config p/python --config p/security-audit --config p/owasp-top-ten \
        --exclude .github || status=1
    exit "$status"

plan *args:
    bun x alchemy plan --stage {{ quote(stage) }} {{ args }}

drift *args: install
    bun x alchemy drift --stage {{ quote(stage) }} --no-input {{ args }}

deploy *args: install
    bun x alchemy deploy --stage {{ quote(stage) }} {{ args }}

destroy *args:
    #!/usr/bin/env bash
    set -euo pipefail
    if [ -z {{ quote(environment) }} ]; then
        echo "Name the environment to destroy, such as: just environment=production destroy" >&2
        exit 1
    fi
    bun x alchemy destroy --stage {{ quote(stage) }} {{ args }}
