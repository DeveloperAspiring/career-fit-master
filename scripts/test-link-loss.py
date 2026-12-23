"""Test only. Drop the primary child after a durable CP2 receipt on the first lease."""
import json
import os
from pathlib import Path
import sys


def run(pipe, root, raw, worker_id, repo):
    sys.path.insert(0, repo)
    from worker import execute

    def exchange(frame):
        pipe.send_bytes(frame)
        ack = pipe.recv_bytes(4096)
        if json.loads(frame)["type"] == "CHECKPOINT" and json.loads(ack)["decision"] == "ACCEPTED":
            os._exit(71)
        return ack

    execute(raw, root, worker_id, exchange, checkpoints=True)


if __name__ == "__main__":
    repo, key, work = sys.argv[1:]
    sys.path.insert(0, repo)
    from dart_link import serve
    serve("PRIMARY", run, Path(key), Path(work), repo)
