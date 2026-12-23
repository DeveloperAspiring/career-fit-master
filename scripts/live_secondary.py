"""Only used for the isolated live fault trial. The ordinary 035 process stays unchanged."""
import json
import os
from pathlib import Path
import sys
import time
import secondary_host


def arm(mode):
    import secondary_local
    from secondary import embedding
    original = secondary_local.local_backend

    def load(lab, models, home):
        backend = original(lab, models, home)
        if mode == "revoke":
            pool = embedding.pool

            def observed(hidden, mask):
                values = pool(hidden, mask)
                (home/"encoder-batch").touch(exist_ok=False)
                # No further inference while the supervisor withdraws this live lease.
                time.sleep(45)
                raise RuntimeError("EXPECTED_REVOKE")

            embedding.pool = observed
        else:
            from memorilla_lab.ab_decoder import GGUF
            logits, generate = GGUF.logits, backend.generate

            def observed(instance):
                values = logits(instance)
                # The model thread can outrun the ACK reader. Require a committed CP2.
                until = time.monotonic()+60
                while time.monotonic() < until:
                    if any(p.with_suffix(".ack").is_file()
                           and p.with_suffix(".ack").read_bytes() == b"ACCEPTED"
                           and json.loads(p.read_bytes()).get("message_type") == "CHECKPOINT"
                           for p in (home/"journal").glob("*/*.json")):
                        break
                    time.sleep(.05)
                else:
                    raise RuntimeError("MISSING_CP2_RECEIPT")
                (home/"gemma-logits").touch(exist_ok=False)
                # Simulate a hard worker loss. No ERROR or CP3 is sent.
                os._exit(77)

            def fault(stage, *args, **kwargs):
                if stage == "GEMMA":
                    GGUF.logits = observed
                return generate(stage, *args, **kwargs)

            backend.generate = fault
        return backend

    secondary_local.local_backend = load


if __name__ == "__main__":
    if sys.argv[1] == "worker" and sys.argv[-1] in ("revoke", "crash"):
        arm(sys.argv.pop())
    secondary_host.main()
