"""
The OpenTelemetry context (attributes sent with a log) goes to the LLM for a
better fix, never into matching, and LLM_CONTEXT=0 leaves the prompt exactly
as it was before context existed.
"""
import json

import pytest

import app as app_module
from test_pipeline_flow import _drain_queue, _rows, groq_reply, pipeline  # noqa: F401  (pytest fixture)

ORIGINAL_PROMPT = (
    "Analyze this server log text: 'Disk full'. "
    "Generate a valid python regular expression pattern replacing changing variables with .* or \d+. "
    "Numbers may contain decimals. Placeholders in angle brackets such as <IP_ADDRESS> replaced "
    "sensitive values: match each one with \S+, never with the placeholder text itself. "
    "Provide a 1-sentence fix."
)


def test_prompt_without_context_is_unchanged():
    assert app_module.build_compile_prompt("Disk full") == ORIGINAL_PROMPT
    assert app_module.build_compile_prompt("Disk full", "") == ORIGINAL_PROMPT


def test_prompt_with_context_adds_a_labelled_block():
    prompt = app_module.build_compile_prompt("Disk full", "exception.type: IOError")
    assert prompt.startswith(ORIGINAL_PROMPT)
    assert "regex from the log text only" in prompt and prompt.endswith("exception.type: IOError")


def test_format_context_drops_ids_and_secrets_from_any_source():
    text = app_module.format_context({"otelTraceID": "abc", "otelSpanID": "1", "api_key": "k",
                                      "err": "dial tcp: lookup kafka: no such host"})
    assert text == "err: dial tcp: lookup kafka: no such host"


def _user_prompt(groq):
    return groq.requests[0]["messages"][1]["content"]


@pytest.mark.asyncio
async def test_context_reaches_the_llm_and_is_stored_but_not_matched(pipeline):
    db, use_groq = pipeline
    groq = use_groq(groq_reply(r"Disk usage at \d+%", "Free space on /var: the log volume is full."))
    context = {"exception.type": "IOError", "service.version": "1.4.2"}
    await app_module.process_payload({"service": "s", "level": "ERROR", "message": "Disk usage at 95%",
                                      "context": context})
    await _drain_queue()
    # A later log with different (or no) context still hits the same rule.
    await app_module.process_payload({"service": "s", "level": "ERROR", "message": "Disk usage at 97%"})

    assert "exception.type: IOError" in _user_prompt(groq) and "service.version: 1.4.2" in _user_prompt(groq)
    rows = _rows(db, "SELECT routed_by, context FROM system_logs ORDER BY id")
    assert rows[0] == ("LLM_COMPILED", json.dumps(context))
    assert rows[1] == ("L1_LOCAL_CACHE", None)


@pytest.mark.asyncio
async def test_llm_context_off_sends_the_original_prompt(pipeline, monkeypatch):
    db, use_groq = pipeline
    groq = use_groq(groq_reply(r"Disk full", "Free disk space."))
    monkeypatch.setattr(app_module, "LLM_CONTEXT", False)
    await app_module.process_payload({"service": "s", "level": "ERROR", "message": "Disk full",
                                      "context": {"exception.type": "IOError"}})
    await _drain_queue()
    assert _user_prompt(groq) == ORIGINAL_PROMPT
