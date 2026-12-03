"""Claude behind the Copilot's OpenAI-shaped chat interface, so the agent loop, evals and recordings run unchanged.

pit.copilot.llm.LLM calls `client.chat.completions.create(model=..., messages=..., tools=..., ...)` and reads
`resp.choices[0].message` (content, tool_calls) and `resp.usage`. ClaudeChat takes those OpenAI-style arguments,
sends them to the Anthropic Messages API with the official SDK, and returns a response of the same shape:

  - system messages become the top-level system prompt; tool results (role "tool") become tool_result blocks in one
    user turn, followed by any user text sent after them; assistant tool calls become tool_use blocks.
  - Prompt caching is on (top-level cache_control): each agent step resends the previous one as its prefix.
  - submit_diagnosis is a strict tool (STRICT_TOOLS): its input always matches its schema.
  - Thinking is off ({"type": "disabled"}, accepted on Claude Haiku 5.5 at its default effort), like the DeepSeek
    setup the evals were measured on. Thinking on would need its blocks sent back each step, which the OpenAI-shaped
    turns can't carry, so it's refused.
  - Sampling parameters (temperature) are not sent: current Claude models reject non-default values.
  - usage: prompt_tokens = uncached input + cache reads + cache writes; prompt_cache_hit_tokens = cache reads;
    cache_write_tokens = cache writes (priced apart, config/llm.toml).
"""

import json
from types import SimpleNamespace

MAX_TOKENS = 16_000
FINISH = {"tool_use": "tool_calls", "end_turn": "stop", "max_tokens": "length", "stop_sequence": "stop",
          "refusal": "refusal", "pause_turn": "stop"}


# Tools sent with strict: true, so their input always matches the schema. Without it, Claude Haiku 5.5 (thinking off)
# sometimes wrote submit_diagnosis's other parameters as text inside root_cause (evals/README.md).
STRICT_TOOLS = {"submit_diagnosis"}


def closed(schema):
    """The schema with additionalProperties: false on every object, as strict tool use requires."""
    if isinstance(schema, dict):
        out = {k: closed(v) for k, v in schema.items()}
        if out.get("type") == "object":
            out["additionalProperties"] = False
        return out
    return [closed(x) for x in schema] if isinstance(schema, list) else schema


def to_claude_tools(tools: list[dict] | None) -> list[dict]:
    out = []
    for t in tools or []:
        f = t["function"]
        schema = f.get("parameters") or {"type": "object", "properties": {}}
        tool = {"name": f["name"], "description": f.get("description") or "", "input_schema": schema}
        if f["name"] in STRICT_TOOLS:
            tool |= {"input_schema": closed(schema), "strict": True}
        out.append(tool)
    return out


def to_claude_messages(messages: list[dict]) -> tuple[str, list[dict]]:
    """OpenAI-style messages -> (system text, Anthropic messages). Consecutive user-side blocks (tool results, then
    any text) go into one user turn, tool results first, as the Messages API requires."""
    system, out = [], []

    def add(role: str, blocks: list[dict]):
        if out and out[-1]["role"] == role:
            out[-1]["content"].extend(blocks)
        else:
            out.append({"role": role, "content": list(blocks)})

    for m in messages:
        role, content = m["role"], m.get("content")
        if role == "system":
            system.append(content or "")
        elif role == "user":
            add("user", [{"type": "text", "text": content or "(empty)"}])
        elif role == "tool":
            add("user", [{"type": "tool_result", "tool_use_id": m["tool_call_id"], "content": content or "(empty)"}])
        elif role == "assistant":
            blocks = [{"type": "text", "text": content}] if content else []
            for c in m.get("tool_calls") or []:
                try:
                    args = json.loads(c["function"]["arguments"] or "{}")
                except json.JSONDecodeError:
                    args = {}
                blocks.append({"type": "tool_use", "id": c["id"], "name": c["function"]["name"], "input": args})
            add("assistant", blocks or [{"type": "text", "text": "(no answer)"}])
        else:
            raise ValueError(f"unsupported message role {role!r}")
    return "\n\n".join(system), out


def to_openai_response(resp) -> SimpleNamespace:
    text = "".join(b.text for b in resp.content if b.type == "text")
    calls = [SimpleNamespace(id=b.id, type="function",
                             function=SimpleNamespace(name=b.name, arguments=json.dumps(b.input, ensure_ascii=False)))
             for b in resp.content if b.type == "tool_use"]
    u = resp.usage
    read, write = u.cache_read_input_tokens or 0, u.cache_creation_input_tokens or 0
    usage = SimpleNamespace(prompt_tokens=u.input_tokens + read + write, completion_tokens=u.output_tokens,
                            prompt_cache_hit_tokens=read, cache_write_tokens=write)
    message = SimpleNamespace(role="assistant", content=text or None, tool_calls=calls or None)
    return SimpleNamespace(id=resp.id, model=resp.model, usage=usage,
                           choices=[SimpleNamespace(index=0, message=message,
                                                    finish_reason=FINISH.get(resp.stop_reason, resp.stop_reason))])


class ClaudeChat:
    """Duck-types the part of the OpenAI client that pit.copilot.llm uses: client.chat.completions.create(...)."""

    def __init__(self, api_key: str, timeout: float, client=None):
        if client is None:
            import anthropic
            client = anthropic.Anthropic(api_key=api_key, timeout=timeout)
        self.anthropic = client
        self.chat = SimpleNamespace(completions=SimpleNamespace(create=self.create))

    def create(self, model: str, messages: list[dict], tools: list[dict] | None = None,
               extra_body: dict | None = None, **_ignored):
        if ((extra_body or {}).get("thinking") or {}).get("type") == "enabled":
            raise ValueError("thinking with Claude isn't supported here (its blocks would have to be sent back)")
        system, msgs = to_claude_messages(messages)
        resp = self.anthropic.messages.create(
            model=model, max_tokens=MAX_TOKENS, system=system, messages=msgs,
            cache_control={"type": "ephemeral"}, thinking={"type": "disabled"},
            **({"tools": to_claude_tools(tools)} if tools else {}))
        return to_openai_response(resp)
