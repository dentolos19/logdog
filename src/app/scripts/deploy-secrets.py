import json
import sys

from dotenv import dotenv_values

keys = (
    "AWS_ACCESS_KEY_ID",
    "AWS_ENDPOINT_URL_S3",
    "AWS_REGION",
    "AWS_SECRET_ACCESS_KEY",
    "DATABASE_URL",
    "MEGABASE_URL",
    "OPENROUTER_API_KEY",
    "OPENROUTER_MODEL",
    "OPENROUTER_REFERER",
    "OPENROUTER_TITLE",
    "SECRET_KEY",
)

values = {**dotenv_values(sys.argv[1]), **dotenv_values(sys.argv[2])}
missing = [key for key in keys if not values.get(key)]
if missing:
    raise SystemExit("Missing secret values: " + ", ".join(missing))

json.dump({key: values[key] for key in keys}, sys.stdout)
