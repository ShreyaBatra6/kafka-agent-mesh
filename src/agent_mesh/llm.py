"""LLM provider factory: the only module that knows how each provider is built.

Everything else depends on LangChain's BaseChatModel interface (invoke,
bind_tools, with_structured_output), so switching provider is one line in
.env. Provider packages are imported lazily: you only install the one you use.
"""

from importlib import import_module

from langchain_core.language_models import BaseChatModel
from pydantic import SecretStr

from agent_mesh.config import Settings

DEFAULT_MODELS = {
    "ollama": "llama3.2:3b",  # ~2 GB, runs on CPU, supports tool calling
    "groq": "openai/gpt-oss-20b",  # fast hosted open-weights model, free tier
    "gemini": "gemini-flash-latest",  # alias Google keeps pointing at the current Flash model
    "anthropic": "claude-haiku-5-5",
}


# How to ask each provider for schema-shaped output (kwargs for
# with_structured_output). json_schema makes the provider constrain output to
# the schema itself. Function calling instead disguises the schema as a tool,
# and gpt-oss on Groq called it 'findings' instead of 'Findings' (rejected).
# Groq's json_schema is best-effort unless strict=True: without it, gpt-oss
# once returned only one of the three required fields.
STRUCTURED_OUTPUT = {
    "ollama": {"method": "json_schema"},
    "groq": {"method": "json_schema", "strict": True},
    "gemini": {"method": "json_schema"},
    "anthropic": {"method": "function_calling"},
}


def model_name(settings: Settings) -> str:
    return settings.llm_model or DEFAULT_MODELS[settings.llm_provider]


def describe(settings: Settings) -> str:
    """e.g. 'groq/openai/gpt-oss-20b': recorded on every investigation for provenance."""
    return f"{settings.llm_provider}/{model_name(settings)}"


def get_chat_model(settings: Settings) -> BaseChatModel:
    model, temperature = model_name(settings), settings.llm_temperature
    timeout = settings.llm_timeout_seconds
    # max_retries=0 everywhere: SDKs retry silently by default (Groq turned
    # one rate-limited call into a 150 s mystery). Two retry layers multiply
    # attempts and hide what is happening, so all retrying lives in one
    # logged, configurable policy: reliability.call_with_retries.
    match settings.llm_provider:
        case "ollama":
            chat = _load("langchain_ollama", "ChatOllama", extra=None)
            return chat(
                model=model,
                base_url=settings.ollama_base_url,
                temperature=temperature,
                client_kwargs={"timeout": timeout},
            )
        case "groq":
            chat = _load("langchain_groq", "ChatGroq", extra="groq")
            key = _require(settings.groq_api_key, "GROQ_API_KEY")
            # gpt-oss models "think" before answering. Low effort was ~3x faster
            # with fewer tokens and no loss of quality on our alerts, which
            # matters with the free tier's tokens-per-minute limit.
            effort = "low" if model.startswith("openai/gpt-oss") else None
            return chat(
                model=model,
                api_key=key,
                temperature=temperature,
                reasoning_effort=effort,
                max_retries=0,
                request_timeout=timeout,
            )
        case "gemini":
            chat = _load("langchain_google_genai", "ChatGoogleGenerativeAI", extra="gemini")
            key = _require(settings.google_api_key, "GOOGLE_API_KEY")
            return chat(
                model=model,
                google_api_key=key,
                temperature=temperature,
                max_retries=0,
                timeout=timeout,
            )
        case "anthropic":
            chat = _load("langchain_anthropic", "ChatAnthropic", extra="anthropic")
            key = _require(settings.anthropic_api_key, "ANTHROPIC_API_KEY")
            return chat(
                model=model,
                api_key=key,
                temperature=temperature,
                max_retries=0,
                timeout=timeout,
            )
    raise ValueError(f"unknown LLM provider {settings.llm_provider!r}")


def _load(module: str, cls: str, extra: str | None) -> type[BaseChatModel]:
    try:
        return getattr(import_module(module), cls)
    except ImportError as exc:
        hint = f'pip install -e ".[{extra}]"' if extra else "pip install -e ."
        raise SystemExit(f"{module} is not installed. Run: {hint}") from exc


def _require(secret: SecretStr | None, env_var: str) -> SecretStr:
    # pydantic-settings reads .env into Settings but does NOT export it to
    # os.environ, so keys are always passed to the client explicitly.
    if secret is None:
        raise SystemExit(f"{env_var} is not set. Add it to .env (see .env.example).")
    return secret
