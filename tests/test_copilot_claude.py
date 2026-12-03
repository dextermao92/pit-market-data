import json
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from pit.copilot.claude import ClaudeChat, to_claude_messages, to_claude_tools
from pit.copilot.llm import LLM, cost_usd, is_peak, load_config, read_log

CFG = load_config()
TOOLS = [{"type": "function", "function": {"name": "get_runs", "description": "Runs on one day",
                                           "parameters": {"type": "object", "properties": {"day": {"type": "string"}}}}}]


def test_messages_map_to_claude_turns():
    system, msgs = to_claude_messages([
        {"role": "system", "content": "You are on call."},
        {"role": "user", "content": "Why no snapshots?"},
        {"role": "assistant", "content": "",
         "tool_calls": [{"id": "toolu_1", "type": "function", "function": {"name": "get_runs", "arguments": '{"day": "2026-10-26"}'}},
                        {"id": "toolu_2", "type": "function", "function": {"name": "read_runbook", "arguments": "{}"}}]},
        {"role": "tool", "tool_call_id": "toolu_1", "content": "82 failed"},
        {"role": "tool", "tool_call_id": "toolu_2", "content": "runbooks/gateway"},
        {"role": "user", "content": "Last step: call submit_diagnosis now."},
    ])
    assert system == "You are on call."
    assert [m["role"] for m in msgs] == ["user", "assistant", "user"]
    assert msgs[1]["content"] == [
        {"type": "tool_use", "id": "toolu_1", "name": "get_runs", "input": {"day": "2026-10-26"}},
        {"type": "tool_use", "id": "toolu_2", "name": "read_runbook", "input": {}}]
    # every tool result in one user turn, before the text that follows them
    assert [b["type"] for b in msgs[2]["content"]] == ["tool_result", "tool_result", "text"]
    assert msgs[2]["content"][0] == {"type": "tool_result", "tool_use_id": "toolu_1", "content": "82 failed"}


def test_assistant_turn_without_text_or_calls_is_not_empty():
    _, msgs = to_claude_messages([{"role": "user", "content": "q"}, {"role": "assistant", "content": ""},
                                  {"role": "user", "content": "Submit your answer with submit_diagnosis."}])
    assert msgs[1]["content"] == [{"type": "text", "text": "(no answer)"}]


def test_tools_map_to_input_schema():
    assert to_claude_tools(TOOLS) == [{"name": "get_runs", "description": "Runs on one day",
                                       "input_schema": TOOLS[0]["function"]["parameters"]}]


def test_submit_diagnosis_is_strict_with_every_object_closed():
    from pit.copilot.agent import SUBMIT

    (tool,) = to_claude_tools([SUBMIT])
    assert tool["strict"] is True
    schema = tool["input_schema"]
    assert schema["additionalProperties"] is False
    assert schema["properties"]["evidence"]["items"]["additionalProperties"] is False
    assert schema["required"] == SUBMIT["function"]["parameters"]["required"]
    assert "additionalProperties" not in SUBMIT["function"]["parameters"]  # the agent's own schema is left alone


class FakeAnthropic:
    def __init__(self):
        self.sent = []
        self.messages = SimpleNamespace(create=self.create)

    def create(self, **kw):
        self.sent.append(kw)
        content = [SimpleNamespace(type="text", text="Looking."),
                   SimpleNamespace(type="tool_use", id="toolu_9", name="get_runs", input={"day": "2026-10-26"})]
        usage = SimpleNamespace(input_tokens=200, output_tokens=50, cache_read_input_tokens=3000,
                                cache_creation_input_tokens=800)
        return SimpleNamespace(id="msg_1", model=kw["model"], content=content, stop_reason="tool_use", usage=usage)


def test_llm_routes_claude_and_logs_cache_writes(tmp_path):
    fake = FakeAnthropic()
    llm = LLM(cfg=CFG | {"llm": CFG["llm"] | {"model": "claude-haiku-5-5"}}, client=ClaudeChat("k", 60, client=fake),
              log_dir=tmp_path)
    resp = llm.chat([{"role": "system", "content": "sys"}, {"role": "user", "content": "q"}], purpose="t", tools=TOOLS)

    msg = resp.choices[0].message
    assert resp.choices[0].finish_reason == "tool_calls"
    assert msg.content == "Looking."
    assert [(c.id, c.function.name, json.loads(c.function.arguments)) for c in msg.tool_calls] == \
        [("toolu_9", "get_runs", {"day": "2026-10-26"})]
    sent = fake.sent[0]
    assert sent["thinking"] == {"type": "disabled"} and sent["cache_control"] == {"type": "ephemeral"}
    assert "temperature" not in sent and sent["system"] == "sys"

    row = read_log(next(tmp_path.glob("*.jsonl")))[0]
    assert (row["prompt_tokens"], row["cache_hit_tokens"], row["cache_miss_tokens"], row["cache_write_tokens"]) == \
        (4000, 3000, 1000, 800)
    assert row["temperature"] is None and row["peak"] is False
    assert row["cost_usd"] == pytest.approx((3000 * 0.01 + 200 * 0.10 + 800 * 0.125 + 50 * 0.50) / 1e6)


def test_claude_has_no_peak_and_deepseek_cost_is_unchanged():
    tuesday_peak = datetime(2026, 11, 10, 2, 30, tzinfo=timezone.utc)
    assert is_peak(tuesday_peak, CFG, "claude-haiku-5-5") is False
    assert is_peak(tuesday_peak, CFG, "deepseek-flash") is True
    usage = {"cache_hit_tokens": 1_000_000, "cache_miss_tokens": 1_000_000, "completion_tokens": 1_000_000,
             "cache_write_tokens": 1_000_000}  # ignored for a model without a cache_write price
    assert cost_usd(usage, "deepseek-flash", tuesday_peak, CFG) == pytest.approx(2 * (0.003 + 0.15 + 0.60))


def test_thinking_on_is_refused():
    with pytest.raises(ValueError, match="thinking"):
        ClaudeChat("k", 60, client=FakeAnthropic()).create(
            model="claude-haiku-5-5", messages=[{"role": "user", "content": "q"}],
            extra_body={"thinking": {"type": "enabled"}})


def test_a_step_without_tool_calls_survives_record_and_replay():
    from pit.copilot.eval import RecordingClient, ReplayClient

    class ProseOnly(FakeAnthropic):
        def create(self, **kw):
            resp = super().create(**kw)
            resp.content, resp.stop_reason = [SimpleNamespace(type="text", text="It was the Gateway.")], "end_turn"
            return resp

    rec = RecordingClient(ClaudeChat("k", 60, client=ProseOnly()))
    rec.chat.completions.create(model="claude-haiku-5-5", messages=[{"role": "user", "content": "q"}])
    msg = ReplayClient(rec.responses).chat.completions.create().choices[0].message
    assert msg.tool_calls is None and msg.content == "It was the Gateway."
