from __future__ import annotations

import builtins
import sys
import types

import pytest

from llm.provider import LLMProviderConfig, create_llm


class _Recorder:
    def __init__(self, **kwargs):
        self.kwargs = kwargs


def test_create_llm_openai_with_valid_credentials(monkeypatch):
    fake_module = types.SimpleNamespace(ChatOpenAI=_Recorder, AzureChatOpenAI=_Recorder)
    monkeypatch.setitem(sys.modules, "langchain_openai", fake_module)

    client = create_llm(
        LLMProviderConfig(provider_name="openai", credentials={"api_key": "sk-test"})
    )

    assert isinstance(client, _Recorder)
    assert client.kwargs["model"] == "gpt-5.4-mini"
    assert client.kwargs["api_key"].get_secret_value() == "sk-test"


def test_create_llm_anthropic_with_valid_credentials(monkeypatch):
    fake_module = types.SimpleNamespace(ChatAnthropic=_Recorder)
    monkeypatch.setitem(sys.modules, "langchain_anthropic", fake_module)

    client = create_llm(
        LLMProviderConfig(provider_name="anthropic", credentials={"api_key": "anthropic-test"})
    )

    assert isinstance(client, _Recorder)
    assert client.kwargs["model_name"] == "claude-sonnet-5-5"
    assert client.kwargs["api_key"].get_secret_value() == "anthropic-test"


def test_create_llm_azure_openai_uses_default_model_without_model_name(monkeypatch):
    fake_module = types.SimpleNamespace(ChatOpenAI=_Recorder, AzureChatOpenAI=_Recorder)
    monkeypatch.setitem(sys.modules, "langchain_openai", fake_module)

    client = create_llm(
        LLMProviderConfig(
            provider_name="azure_openai",
            credentials={
                "api_key": "azure-key",
                "azure_endpoint": "https://azure.example.test",
                "api_version": "2025-01-01-preview",
            },
        )
    )

    assert isinstance(client, _Recorder)
    assert client.kwargs["model"] == "gpt-5.4-mini"


def test_create_llm_azure_openai_with_valid_credentials(monkeypatch):
    fake_module = types.SimpleNamespace(ChatOpenAI=_Recorder, AzureChatOpenAI=_Recorder)
    monkeypatch.setitem(sys.modules, "langchain_openai", fake_module)

    client = create_llm(
        LLMProviderConfig(
            provider_name="azure_openai",
            credentials={
                "api_key": "azure-key",
                "azure_endpoint": "https://azure.example.test",
                "api_version": "2025-01-01-preview",
            },
            model_name="gpt-4o-mini",
        )
    )

    assert isinstance(client, _Recorder)
    assert client.kwargs["model"] == "gpt-4o-mini"
    assert client.kwargs["api_key"].get_secret_value() == "azure-key"
    assert client.kwargs["azure_endpoint"] == "https://azure.example.test"
    assert client.kwargs["api_version"] == "2025-01-01-preview"


def test_create_llm_missing_credentials_raises_value_error():
    with pytest.raises(ValueError, match="Missing credentials"):
        create_llm(LLMProviderConfig(provider_name="openai", credentials={}))


def test_create_llm_missing_credentials_fails_before_import(monkeypatch):
    imports: list[str] = []
    real_import = builtins.__import__

    def tracking_import(name, globals=None, locals=None, fromlist=(), level=0):
        imports.append(name)
        return real_import(name, globals, locals, fromlist, level)

    monkeypatch.setattr(builtins, "__import__", tracking_import)

    with pytest.raises(ValueError, match="Missing credentials"):
        create_llm(LLMProviderConfig(provider_name="openai", credentials={}))

    assert not any(name == "langchain_openai" or name.startswith("langchain_") for name in imports)


def test_create_llm_azure_openai_requires_all_credentials():
    with pytest.raises(ValueError, match="azure_endpoint, api_version"):
        create_llm(
            LLMProviderConfig(
                provider_name="azure_openai",
                credentials={"api_key": "sk-test"},
            )
        )


def test_create_llm_unsupported_provider_raises_value_error():
    with pytest.raises(ValueError, match="Unsupported provider"):
        create_llm(LLMProviderConfig(provider_name="bogus", credentials={"api_key": "x"}))


def test_create_llm_lazy_import_failure_is_explicit(monkeypatch):
    monkeypatch.delitem(sys.modules, "langchain_openai", raising=False)

    real_import = __import__

    def _fake_import(name, globals=None, locals=None, fromlist=(), level=0):
        if name == "langchain_openai":
            raise ImportError("missing")
        return real_import(name, globals, locals, fromlist, level)

    monkeypatch.setattr("builtins.__import__", _fake_import)

    with pytest.raises(ImportError, match="langchain_openai"):
        create_llm(LLMProviderConfig(provider_name="openai", credentials={"api_key": "sk-test"}))
