import pytest

from agent_mesh.config import Settings
from agent_mesh.llm import DEFAULT_MODELS, describe, get_chat_model, model_name


def settings(**overrides) -> Settings:
    # _env_file=None: ignore the developer's local .env so tests are reproducible.
    return Settings(_env_file=None, **overrides)


def test_each_provider_has_a_default_model_and_override_wins():
    assert model_name(settings(llm_provider="groq")) == DEFAULT_MODELS["groq"]
    assert model_name(settings(llm_provider="groq", llm_model="x/y")) == "x/y"
    assert describe(settings(llm_provider="ollama")) == "ollama/" + DEFAULT_MODELS["ollama"]


def test_ollama_is_the_default_and_needs_no_key():
    from langchain_ollama import ChatOllama

    llm = get_chat_model(settings())
    assert isinstance(llm, ChatOllama)
    assert llm.temperature == 0.0


def test_missing_api_key_fails_fast_with_a_hint():
    pytest.importorskip("langchain_groq")
    with pytest.raises(SystemExit, match="GROQ_API_KEY is not set"):
        get_chat_model(settings(llm_provider="groq"))


def test_api_keys_never_appear_in_reprs():
    s = settings(groq_api_key="gsk_super_secret")
    assert "gsk_super_secret" not in repr(s)
    assert s.groq_api_key.get_secret_value() == "gsk_super_secret"
