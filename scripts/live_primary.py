"""Fault probe for the first lease only. Wait for an actual streamed Qwen token."""
from http.client import HTTPConnection
import os
from pathlib import Path
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"slave/primary"))
import worker
from primary_io import canonical, check, parse


class Probe(worker.LocalQwen):
    def _call(self, path, body, remaining):
        if body is None:
            return super()._call(path, body, remaining)
        check(path == "chat/completions" and os.environ["PRIMARY_DISABLE_CACHE"] == "1")
        payload = parse(body)
        payload.update(stream=True, cache_prompt=False)
        conn = HTTPConnection("127.0.0.1", self.port, timeout=min(remaining(), 480))
        try:
            conn.request("POST", "/v1/"+path, canonical(payload), self.headers)
            response = conn.getresponse()
            check(response.status == 200)
            for raw in response:
                if not raw.startswith(b"data:") or b"[DONE]" in raw:
                    continue
                event = parse(raw[5:].strip())
                check(event.get("model", self.model) == self.model)
                choice = event["choices"][0]
                if choice["delta"].get("content") and not choice.get("finish_reason"):
                    (Path(sys.argv[1])/"primary-token").touch(exist_ok=False)
                    time.sleep(30)  # The test owner must terminate the process.
                    break
        finally:
            conn.close()
        raise RuntimeError("EXPECTED_INTERRUPT")


if __name__ == "__main__":
    worker.LocalQwen = Probe
    sys.exit(worker.main(sys.argv[1:]))
