"""Offline isolated 004/019 peer. No database grants or direct slave-to-slave calls."""
from datetime import UTC, datetime, timedelta
from pathlib import Path
from queue import Queue
import sys
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
SDK = ROOT/"slave/secondary/src"
sys.path[:0] = [str(ROOT/"slave/primary"), str(SDK)]
from primary_projection import project, verify_projection
from secondary import wire004
from secondary.checkpoint import Store
from secondary.contracts import canonical, decode, digest, require, sha
from secondary.ingestion import ingest
from secondary.interop import Bridge, assign_frame, context
from secondary.recovery import Journal
from secondary.service import Service
from secondary.worker import Worker


from secondary_local import checked_generation, local_backend


def run_worker(job, store, state, backend):
    reports = Queue()
    w = Worker(job["worker_id"])
    journal = Journal(state, w.worker_id)
    bridge = Bridge(store, journal)
    service = Service(w, journal, store, backend, reports.put, verify_projection)
    uid = str(uuid4())
    store.put("bindings/"+uid+".json", canonical(job))
    raw = assign_frame(job, uid, str(uuid4()))
    assignment = wire004.decode(raw)
    checkpoint = None
    try:
        service.receive(bridge.receive(raw))
        while True:
            msg = reports.get(timeout=3600)
            report = wire004.decode(bridge.send(msg))
            wire004.require_report_for(report, assignment)
            kind, body = report["type"], msg["body"]
            print(kind, body.get("substep", ""), body.get("code", ""), flush=True)
            ack = wire004.encode(dict(context(job), type="RECEIPT", decision="ACCEPTED",
                                      messageId=report["messageId"], reportHash=report["payloadHash"]))
            if kind == "SUBMIT":
                require(bridge.send(msg) == wire004.encode({k:v for k,v in report.items() if k!="payloadHash"}))
            service.receive(bridge.receive(ack))
            require(kind != "ERROR", body.get("code", "REJECTED"))
            if kind in ("CHECKPOINT", "SUBMIT"):
                data = store.read(body["artifact_ref"])
                require(sha(data) == body["artifact_hash"] == report["artifactHash"])
                if kind == "SUBMIT":
                    return checkpoint, decode(data)
                checkpoint = {k: body[k] for k in ("point","substep","artifact_ref","artifact_hash","format_version")}
                checkpoint.update(checkpoint_id="1", producer_lease_epoch=job["lease_epoch"])
    finally:
        service.close()


def main(root, lab, models):
    # A frozen authorized snapshot from a disposable acceptance database. Never a live grant.
    require(root.parent == ROOT/"runs" and root.name.startswith("trial-") and not (root/"blocked.ok").exists())
    snapshot = decode((root/"snapshot.json").read_bytes())
    current = dict(stage="PRIMARY", status="DONE", is_current=True, validity="VALID",
                   corp_code=snapshot["corp"], receipt_no=snapshot["receipt"], version_id=str(snapshot["version"]),
                   input_result_id=str(snapshot["result"]), input_validity_version=str(snapshot["validity"]),
                   input_hash=snapshot["inputHash"], artifact_hash=snapshot["artifactHash"])
    home = root/("secondary-"+uuid4().hex)
    (home/"store").mkdir(parents=True)
    (home/"state").mkdir()
    print(home.name, flush=True)
    store, state = Store(home/"store"), Store(home/"state")
    backend = local_backend(lab, models, home)
    try:
        def after(minutes):
            return (datetime.now(UTC)+timedelta(minutes=minutes)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        job = dict(schema="secondary-assignment-v1", stage="SECONDARY", worker_id="2", task_id="2",
                   attempt_id="2", lease_epoch="1", release_id="2", policy_version="trial-v1",
                   accept_by=after(5), lease_until=after(90), run_until=after(90), resume=None,
                   **{k: current[k] for k in ("corp_code","receipt_no","version_id","input_result_id","input_validity_version")})
        binding, = (root/"bindings").iterdir()
        sealed = project(store, job, current, binding, root/"vault"/current["artifact_hash"], backend.profile)
        manifest, blocks = ingest(sealed, store.read)
        print("blocks", len(blocks), flush=True)
        cp, result = run_worker(sealed, store, state, backend)
        require(cp and result["checkpoint_hash"] == cp["artifact_hash"])
        verify_projection(store, sealed, manifest, blocks)
        for claim in result["claims"]:
            row = blocks[claim["source"]]
            require(claim["quote"] == row["text"] and claim["locator"] == row["locator"]
                    and claim["quote_hash"] == row["text_hash"])
        resume = dict(sealed, resume=cp, lease_epoch="2", attempt_id="3", accept_by=after(5))
        _, again = run_worker(resume, store, state, backend)
        require(again["claims"] == result["claims"] and again["checkpoint_hash"] == cp["artifact_hash"])
        print(result["status"], "claims", len(result["claims"]), "calls", len(result["trace"]), "resume OK")
    finally:
        backend.gemma.close()


if __name__ == "__main__":
    main(*(Path(p).resolve(strict=True) for p in sys.argv[1:]))
