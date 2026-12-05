"""Stand-in for `claude -p --input-format stream-json --output-format stream-json`.

Reads user messages from stdin, emits init once, then assistant + result per message.
A message containing "FAIL" produces an error result.
"""

import json
import sys

print(json.dumps({"type": "system", "subtype": "init", "session_id": "sess-123"}), flush=True)
for line in sys.stdin:
    msg = json.loads(line)
    text = msg["message"]["content"]
    reply = f"echo: {text}"
    print(json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": reply}]}}), flush=True)
    print(json.dumps({"type": "result", "is_error": "FAIL" in text, "result": reply}), flush=True)
