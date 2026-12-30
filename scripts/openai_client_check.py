#!/usr/bin/env python3
"""Checks a node with the official OpenAI Python client.

    pip install openai
    python3 scripts/openai_client_check.py http://127.0.0.1:8752/v1 smol

Only the base URL is changed; everything else is the stock client.
"""
import sys
from openai import OpenAI

base = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8742/v1"
model = sys.argv[2] if len(sys.argv) > 2 else "smol"
client = OpenAI(base_url=base, api_key="not-needed")

names = [m.id for m in client.models.list().data]
print("models:", names)
assert model in names, f"{model} is not listed"

raw = client.chat.completions.with_raw_response.create(
    model=model, max_tokens=24,
    messages=[{"role": "user", "content": "Name one color."}])
resp = raw.parse()
print("non-streaming:", repr(resp.choices[0].message.content))
print("  served by:", raw.headers.get("x-piedpeer-served-by"))
print("  model id: ", raw.headers.get("x-piedpeer-model-id"))
print("  usage:    ", resp.usage.prompt_tokens, "prompt +", resp.usage.completion_tokens, "completion tokens")
assert resp.choices[0].message.content

print("streaming: ", end="")
chunks = 0
stream = client.chat.completions.create(
    model=model, max_tokens=24, stream=True,
    stream_options={"include_usage": True},
    messages=[{"role": "user", "content": "Count from one to five."}])
usage = None
for ev in stream:
    if ev.usage:
        usage = ev.usage
    if ev.choices and ev.choices[0].delta.content:
        chunks += 1
        print(ev.choices[0].delta.content, end="", flush=True)
print(f"\n  {chunks} chunks, usage: {usage.completion_tokens if usage else 'n/a'} completion tokens")
assert chunks > 1

comp = client.completions.create(model=model, prompt="The capital of France is", max_tokens=8)
print("completions:", repr(comp.choices[0].text))

try:
    client.chat.completions.create(model="no-such-model", messages=[{"role": "user", "content": "x"}])
    raise SystemExit("expected an error for an unknown model")
except Exception as e:  # the client raises NotFoundError with our message
    print("unknown model ->", type(e).__name__)

# Cancel: stop reading a long stream early; the node must free the slot.
stream = client.chat.completions.create(
    model=model, max_tokens=2000, stream=True,
    messages=[{"role": "user", "content": "Write a very long story."}])
for i, ev in enumerate(stream):
    if i == 5:
        break
stream.close()
print("cancelled a long stream after 5 chunks")
print("OK")
