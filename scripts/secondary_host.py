"""Local 004 process boundary. Only the authenticated Java supervisor changes DB state."""
from datetime import datetime, UTC, timedelta
import os
from pathlib import Path
from queue import Queue
import sys

sys.path[:0] = [str(Path(__file__).resolve().parents[1]/"slave/primary"), sys.argv[2]]
from primary_projection import prepare, verify_projection
from secondary import wire004
from secondary.checkpoint import Store, validate_bundle
from secondary.citation import lineage, result
from secondary.contracts import (canonical, decode, digest, fields, fingerprint, require, Fault)
from secondary.ingestion import ingest, PROFILE
from secondary.interop import Bridge
from secondary.recovery import Journal
from secondary.service import Service
from secondary.worker import Worker


def stamp(us):
    return (datetime(1970, 1, 1, tzinfo=UTC)+timedelta(microseconds=us)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def seal(root, store, args):
    cur = args["current"]
    profile = args["profile"]
    fields(profile, " ".join(PROFILE))
    for value in profile.values():
        fingerprint(value)
    base = {key: cur[key] for key in ("corp_code","receipt_no","version_id",
                                      "input_result_id","input_validity_version")}
    base.update(release_id=args["release"], policy_version=args["policy"])
    sealed = prepare(store, base, cur, root/"bindings"/args["binding"],
                     root/"vault"/cur["artifact_hash"], profile)
    store.put("plans/"+sealed["input_hash"]+".json", canonical(sealed))
    print(sealed["input_hash"], flush=True)


def bind(store, args):
    frame = wire004.decode(canonical(args["frame"]))
    require(frame["type"] == "ASSIGN")
    sealed = decode(store.read("plans/"+frame["inputHash"]+".json"))
    job = dict(sealed, schema="secondary-assignment-v1", stage="SECONDARY",
               worker_id=str(frame["workerId"]), task_id=str(frame["taskId"]),
               attempt_id=str(frame["attemptId"]), lease_epoch=str(frame["leaseEpoch"]),
               accept_by=stamp(frame["acceptByUs"]), lease_until=stamp(frame["leaseUntilUs"]),
               run_until=stamp(frame["leaseUntilUs"]), resume=None)
    require(job["input_hash"] == frame["inputHash"])
    if "resumeId" in frame:
        cp = args["resume"]
        payload = decode(store.read("vault/"+cp))
        require(digest(payload) == cp and int(payload["lease_epoch"]) < frame["leaseEpoch"])
        job["resume"] = dict(checkpoint_id=str(frame["resumeId"]), point="CP2", substep="CANDIDATES_READY",
                             producer_lease_epoch=payload["lease_epoch"], artifact_ref="vault/"+cp,
                             artifact_hash=cp, format_version="secondary-candidates-v1")
    manifest, blocks = ingest(job, store.read)
    verify_projection(store, job, manifest, blocks)
    require(manifest["route"] == "GEMMA" and not manifest["allow_external"])
    if job["resume"]:
        validate_bundle(payload, job, blocks)
    store.put("assignments/"+job["attempt_id"]+".json", canonical(job))


def validate(store, args):
    job = decode(store.read("assignments/"+args["attempt"]+".json"))
    manifest, blocks = ingest(job, store.read)
    verify_projection(store, job, manifest, blocks)
    require(job["input_hash"] == args["input"] and job["task_id"] == args["task"]
            and job["lease_epoch"] == args["epoch"] and job["attempt_id"] == args["attempt"])
    obj = decode(store.read("vault/"+args["hash"]))
    require(digest(obj) == args["hash"] and all(obj[k] == v for k,v in lineage(job).items()))
    if args["point"] == "CP2":
        validate_bundle(obj, job, blocks)
        return
    cp = decode(store.read("vault/"+args["checkpoint"]))
    require(digest(cp) == args["checkpoint"] == obj["checkpoint_hash"])
    validate_bundle(cp, job, blocks)
    if job["resume"]:
        require(job["resume"]["artifact_hash"] == args["checkpoint"]
                and cp["lease_epoch"] == job["resume"]["producer_lease_epoch"]
                and cp["attempt_id"] != job["attempt_id"])
    else:
        require(all(cp[k] == v for k,v in lineage(job).items()))
    keys = list(dict.fromkeys(row["source"] for group in cp["rows"] for row in group))
    trace = obj["trace"]
    require(trace[:len(cp["trace"])] == cp["trace"] and len(trace) == len(cp["trace"])+bool(keys))
    if keys:
        call = trace[-1]
        fields(call, "stage prompt_hash answer_hash text_in soft_in generated elapsed_ms")
        require(call["stage"] == "GEMMA" and call["soft_in"] == 0
                and 0 < call["generated"] <= 320 and 0 < call["text_in"] <= 8192-320
                and call["elapsed_ms"] >= 0)
        fingerprint(call["prompt_hash"])
        fingerprint(call["answer_hash"])
    claims = obj["claims"]
    require(isinstance(claims, list) and len(claims) <= 5)
    answer = "\n".join(f"[{row['source']}] {row['text']}" for row in claims) or "없음"
    expected = result(job, blocks, answer, keys, trace, args["checkpoint"])
    require(canonical(expected) == canonical(obj), "RESULT_MISMATCH")


class WorkStore(Store):
    def __init__(self, root, trusted):
        super().__init__(root)
        self.trusted = trusted

    def read(self, name):
        if name.startswith(("inputs/", "vault/")):
            return self.trusted.read(name)
        return super().read(name)


def worker(store, frame, config, output):
    msg = wire004.decode(frame)
    job = decode(store.read(f"assignments/{msg['attemptId']}.json"))
    home = store.root/"work"/job["attempt_id"]
    home.mkdir(parents=True, exist_ok=True)
    work = WorkStore(home, store)
    work.put("bindings/"+msg["manifestId"]+".json", canonical(job))
    w = Worker(job["worker_id"])
    journal = Journal(work, w.worker_id)
    bridge = Bridge(work, journal)
    events = Queue()
    report = bridge.receive(frame)
    require(report == job)
    if config[0] == "fixture":
        sys.path.insert(0, str(Path(sys.argv[2]).parent/"tests"))
        from stub_backend import Scripted
        backend = Scripted()
    else:
        class LazyBackend:
            loaded = None

            def __getattr__(self, name):
                if self.loaded is None:
                    if config[0] == "bundled":
                        from secondary_ai.runtime import local_backend
                        self.loaded = local_backend(Path(config[1]), home)
                    else:
                        from secondary_local import local_backend
                        self.loaded = local_backend(Path(config[0]), Path(config[1]), home)
                return getattr(self.loaded, name)

        backend = LazyBackend()
    service = Service(w, journal, work, backend, events.put, verify_projection)
    try:
        service.receive(report)
        while True:
            event = events.get(timeout=3600)
            raw = bridge.send(event)
            output.write(raw+b"\n")
            output.flush()
            ack = bridge.receive(sys.stdin.buffer.readline(4098).strip())
            service.receive(ack)
            if ack["decision"] != "ACCEPTED" or event["message_type"] in ("ERROR","SUBMIT"):
                break
    finally:
        service.close()
        loaded = getattr(backend, "loaded", backend)
        if hasattr(loaded, "gemma"):
            loaded.gemma.close()


class PublishedStore(Store):
    """Guard Windows path validation and rename together across CP0 producers."""
    def put(self, name, raw):
        if os.name != "nt":
            return self.publish(name, raw)
        import msvcrt
        import time
        # Private, fixed lock file. Close releases the byte lock even on worker death.
        # Keep the expensive primary replay and all model calls outside this section.
        with (self.root / ".publish.lock").open("a+b") as lock:
            deadline = time.monotonic() + 10
            lock.seek(0)
            while True:
                try:
                    msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
                    break
                except PermissionError:
                    if time.monotonic() >= deadline:
                        raise
                    time.sleep(.01)
            return self.publish(name, raw)

    def publish(self, name, raw):
        import time
        for attempt in range(5):
            try:
                if self.path(name).is_file():
                    require(self.read(name) == raw, "ARTIFACT_CONFLICT")
                else:
                    super().put(name, raw)
                return
            except PermissionError:
                if attempt == 4:
                    raise
                time.sleep(.04 * (attempt+1))


def main():
    command, _, directory = sys.argv[1:4]
    root = Path(directory)
    store = PublishedStore(root/"secondary")
    if command == "worker":
        output = os.fdopen(os.dup(1), "wb")
        os.dup2(2, 1)
        worker(store, sys.stdin.buffer.readline(4098).strip(), sys.argv[4:], output)
    else:
        args = decode(sys.stdin.buffer.read(32768))
        if command == "seal":
            seal(root, store, args)
        elif command == "bind":
            bind(store, args)
        elif command == "validate":
            validate(store, args)
        else:
            raise Fault("BAD_COMMAND")


if __name__ == "__main__":
    try:
        main()
    except OSError as error:
        print(type(error).__name__, error.errno, flush=True)
        sys.exit(3)
    except (ValueError, KeyError, TypeError, IndexError, AttributeError, RecursionError) as error:
        # Report only code locations. Keep document content and local paths private.
        import traceback
        frames = traceback.extract_tb(error.__traceback__)
        location = frames[-2] if isinstance(error, Fault) and len(frames) > 1 else frames[-1]
        print(type(error).__name__, Path(location.filename).stem, location.lineno, flush=True)
        sys.exit(2)
