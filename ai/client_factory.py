"""
AI client factory — returns an OpenAI-compatible async client for the
configured provider (openai | groq).
CAT-441

Usage
-----
    from ai.client_factory import make_chat_client, get_chat_model

    client = make_chat_client()
    model  = get_chat_model()
    response = await client.chat.completions.create(model=model, ...)

Notes
-----
- Groq exposes an OpenAI-compatible REST API, so the same `openai.AsyncOpenAI`
  client works for both providers — only the base_url and api_key differ.
- Embeddings are *always* served by OpenAI because Groq has no embeddings
  endpoint.  Use `openai.AsyncOpenAI(api_key=settings.openai_api_key)` directly
  in embedding code and do not call this factory there.
- `response_format={"type": "json_object"}` is supported by Groq for most
  modern models (llama-3.x, mixtral).  If you switch to an unsupported model
  you may need to parse JSON from the raw response text instead.
"""
import structlog
import openai

from utils.config import settings

logger = structlog.get_logger()

_GROQ_BASE_URL = "https://api.groq.com/openai/v1"
_VALID_PROVIDERS = ("openai", "groq")


def make_chat_client() -> openai.AsyncOpenAI:
    """Return an async OpenAI-compatible client for the active AI provider.

    - ``AI_PROVIDER=openai``  →  standard OpenAI endpoint
    - ``AI_PROVIDER=groq``    →  Groq endpoint (same SDK, different base_url)
    """
    provider = settings.ai_provider.lower()

    if provider not in _VALID_PROVIDERS:
        logger.warning(
            "Unknown AI_PROVIDER; falling back to openai",
            ai_provider=settings.ai_provider,
            valid=_VALID_PROVIDERS,
        )
        provider = "openai"

    if provider == "groq":
        if not settings.groq_api_key:
            raise ValueError(
                "AI_PROVIDER is set to 'groq' but GROQ_API_KEY is empty. "
                "Set GROQ_API_KEY in your .env file."
            )
        logger.info("Using Groq as AI provider", model=settings.groq_model)
        return openai.AsyncOpenAI(
            api_key=settings.groq_api_key,
            base_url=_GROQ_BASE_URL,
        )

    logger.info("Using OpenAI as AI provider", model=settings.openai_model)
    return openai.AsyncOpenAI(api_key=settings.openai_api_key)


def get_chat_model() -> str:
    """Return the model name for the active AI provider."""
    provider = settings.ai_provider.lower()
    if provider == "groq":
        return settings.groq_model
    return settings.openai_model
