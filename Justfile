set dotenv-load
set dotenv-filename := dotenv_path
set dotenv-override

environment := ""
dotenv_file := if environment == "" { ".env" } else { ".env." + environment }
dotenv_path := "src/app/" + dotenv_file

setup: install
    just environment={{ quote(environment) }} migrate
    just environment={{ quote(environment) }} decompose

install:
    cd src/app && bun install --frozen-lockfile
    cd src/server && uv sync --frozen

start: compose
    cd src/server && uv run --env-file {{ quote(dotenv_file) }} sh -c 'cd ../app && bun run dev' & \
    cd src/server && uv run --env-file {{ quote(dotenv_file) }} src/main.py & \
    wait
    just environment={{ quote(environment) }} decompose

compose:
    if [ "${CI:-false}" != "true" ]; then docker compose up --detach --wait; fi

decompose:
    if [ "${CI:-false}" != "true" ]; then docker compose down; fi

build:
    cd src/app && bun run build

check:
    cd src/app && bun lint --fix && bun fmt && bun check --no-script
    cd src/server && uv run ruff check --fix && uv run ruff format && uv run ty check

test:
    cd src/app && bun test
    cd src/server && uv run python -m unittest discover -s tests

migrate: compose
    if [ "${CI:-false}" != "true" ]; then docker compose exec -T database psql -v ON_ERROR_STOP=1 -U logdog -d postgres -f /docker-entrypoint-initdb.d/init.sql; fi
    cd src/server && if [ -f {{ quote(dotenv_file) }} ]; then uv run --env-file {{ quote(dotenv_file) }} alembic upgrade head; else uv run alembic upgrade head; fi

deploy: install build
    #!/usr/bin/env bash
    set -euo pipefail
    test -f {{ quote(dotenv_path) }}
    mkdir -p .tmp
    secrets_file="$(mktemp "$(pwd)/.tmp/deploy-secrets.XXXXXX")"
    trap 'rm -f "$secrets_file"' EXIT
    (cd src/server && uv run python ../app/scripts/deploy-secrets.py {{ quote(dotenv_file) }} {{ quote("../app/" + dotenv_file) }}) > "$secrets_file"
    CI=true just environment={{ quote(environment) }} migrate
    cd src/app
    bun run deploy --prebuilt --secrets-file "$secrets_file"
