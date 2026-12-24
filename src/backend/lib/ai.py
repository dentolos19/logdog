from langchain_openrouter import ChatOpenRouter
from pydantic import BaseModel

from environment import (
    OPENROUTER_API_KEY,
    OPENROUTER_MODEL,
    OPENROUTER_REFERER,
    OPENROUTER_TITLE,
)

REQUEST_TIMEOUT_MS = 60_000


class GenerativeModel:
    def __init__(self):
        self.client = ChatOpenRouter(
            model=OPENROUTER_MODEL.get_secret_value(),
            temperature=0.5,
            max_tokens=2048,
            api_key=OPENROUTER_API_KEY.get_secret_value(),
            app_title=OPENROUTER_TITLE.get_secret_value(),
            app_url=OPENROUTER_REFERER.get_secret_value(),
            timeout=REQUEST_TIMEOUT_MS,
            # Retries go on for up to 150 seconds. Zero would leave the SDK's own default, one hour.
            max_retries=1,
        )

    def generate_structured[Generated: BaseModel](
        self,
        prompt: str,
        schema: type[Generated],
        system_prompt: str | None = None,
    ) -> Generated:
        messages = []
        if system_prompt:
            messages.append(("system", system_prompt))
        messages.append(("human", prompt))

        structured_client = self.client.with_structured_output(
            schema, method="function_calling"
        )
        return schema.model_validate(structured_client.invoke(messages))
