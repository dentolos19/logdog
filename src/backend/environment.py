import os

from pydantic import SecretStr


def _get_env_var(key: str, default: str | None = None) -> SecretStr:
    value = os.environ.get(key)
    if value is None:
        value = default
    if value is None:
        raise ValueError(f"Environment variable '{key}' is not defined.")
    return SecretStr(value.strip().strip("'\"").strip())


# The Worker passes its secrets from Infisical and the OpenRouter referer and title it derives from the stage
# (decision 0006); D1 and R2 are reached through `LOGDOG_DATA_URL` instead (decision 0004).
SECRET_KEY = _get_env_var("SECRET_KEY")

OPENROUTER_API_KEY = _get_env_var("OPENROUTER_API_KEY")
OPENROUTER_TITLE = _get_env_var("OPENROUTER_TITLE", "Logdog")
OPENROUTER_REFERER = _get_env_var("OPENROUTER_REFERER", "https://dennise.me")
OPENROUTER_MODEL = _get_env_var("OPENROUTER_MODEL", "openrouter/auto")
