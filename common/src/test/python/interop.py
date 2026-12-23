"""Test-only JSON frame round trip. Base64 keeps invalid UTF-8 intact."""
import base64
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[4] / "slave" / "primary"))
from primary_message import Invalid, decode, encode

for line in sys.stdin.buffer:
    try:
        fields = dict(decode(base64.b64decode(line, validate=False)))
        fields.pop("payloadHash")
        print(base64.b64encode(encode(fields)).decode("ascii"), flush=True)
    except Invalid as exc:
        print(str(exc), flush=True)
