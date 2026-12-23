"""Recheck a completed 037 run without the disposable database or any model call."""
import hashlib
import json
from pathlib import Path


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def one(paths):
    path, = paths
    return path


def audit(root, storage):
    evidence = read(root/"secondary-check.json")
    first, second = read(root/"primary-ready"), evidence["adopted"]
    receipt = first["receipt"]
    require(evidence["case"] == "full-live" and evidence["live"] and not evidence["primaryCache"],
            "not a live trial")
    require(first == read(root/"snapshot.json") and first["result"] == evidence["parent"], "primary")
    manifest = one(root.glob("bindings/*/manifest.json"))
    meta = read(manifest)["metadata"]
    digest = sha((manifest.parent/"source.zip").read_bytes())
    source = read(storage/"state.json")
    run, = [key for key, batch in source["batches"].items()
            if batch["state"] == "COMPLETE" and batch["items"].get(receipt, {}).get("archiveHash") == digest]
    require(sha(one(storage.rglob(digest+".zip")).read_bytes()) == digest == meta["archive_hash"]
            and source["reports"][receipt]["current"] == meta["content_hash"], "collection")
    require((root/"primary-token").is_file() and not any((root/"attempts").rglob("cache")), "cache")
    jobs = sorted((read(p) for p in root.glob("attempts/*/*/assignment/job")), key=lambda a:a["leaseEpoch"])
    require(len(jobs)==2 and [a["leaseEpoch"] for a in jobs]==[1,2] and jobs[1]["resumeId"]>0
            and jobs[0]["attemptId"]!=jobs[1]["attemptId"]
            and all(a["inputHash"]==first["inputHash"] for a in jobs), "primary reallocation")
    primary = root/"vault"/first["artifactHash"]
    descriptor = primary/"artifact.json"
    require(sha(descriptor.read_bytes()) == first["artifactHash"], "primary artifact")
    for name, fingerprint in read(descriptor)["files"].items():
        require(Path(name).name == name and sha((primary/name).read_bytes()) == fingerprint, "primary file")
    calls = (primary/"model.jsonl").read_bytes().splitlines()
    require(calls and all(json.loads(row)["response"] for row in calls), "no live review")
    rows = {item["block_id"]:item for item in map(json.loads,(primary/"reviewed.jsonl").read_bytes().splitlines())}
    index = read(primary/"reviewed-index.json")
    area = root/"secondary"
    retired, lost, adopted = [read(area/f"assignments/{evidence[k]}.json")
                              for k in ("revokedAttempt","resumedFrom","attempt")]
    require(retired["task_id"] != adopted["task_id"] and retired["input_hash"] != adopted["input_hash"]
            and retired["policy_version"] != adopted["policy_version"] and not lost["resume"], "retirement")
    require(lost["input_hash"] == adopted["input_hash"] == second["inputHash"]
            and lost["task_id"] == adopted["task_id"] == str(evidence["task"])
            and lost["lease_epoch"] == "1" and adopted["lease_epoch"] == "2"
            and adopted["policy_version"] == evidence["policy"], "secondary reallocation")
    def reports(job):
        base = area/"work"/job["attempt_id"]/"journal"/job["worker_id"]
        events = []
        for path in base.glob("*.json"):
            event = read(path)
            require(all(job[k]==event[k] for k in ("worker_id","task_id","attempt_id","lease_epoch")), "ownership")
            events.append((event["message_type"],event["body"].get("substep")))
            if event["message_type"] in ("CHECKPOINT","SUBMIT"):
                require(path.with_suffix(".ack").read_bytes() == b"ACCEPTED", "receipt")
        return events
    stopped, interrupted, completed = map(reports,(retired,lost,adopted))
    require((area/"work"/retired["attempt_id"]/"encoder-batch").is_file()
            and (area/"work"/lost["attempt_id"]/"gemma-logits").is_file(), "fault signals")
    require(not any(k in ("CHECKPOINT","SUBMIT") for k,_ in stopped)
            and not any(k in ("SUBMIT","ERROR") for k,_ in interrupted)
            and ("CHECKPOINT","CANDIDATES_READY") in interrupted
            and ("PROGRESS","RESTORED") in completed and ("SUBMIT","SUBMIT_CANDIDATE") in completed
            and not any(k=="CHECKPOINT" or step=="EMBEDDED" for k,step in completed), "fault outcomes")
    def artifact(fingerprint):
        data = (area/"vault"/fingerprint).read_bytes()
        require(sha(data)==fingerprint, "secondary artifact")
        return json.loads(data)
    result = artifact(second["artifactHash"])
    cp = artifact(result["checkpoint_hash"])
    require(result["checkpoint_hash"] == adopted["resume"]["artifact_hash"]
            and result["trace"][:len(cp["trace"])] == cp["trace"], "resume")
    for obj,job in ((cp,lost),(result,adopted)):
        require(all(job[k]==obj[k] for k in ("worker_id","task_id","attempt_id","lease_epoch","input_hash",
                                              "policy_version","input_result_id","input_validity_version"))
                and obj["input_result_id"] == str(first["result"])
                and obj["input_validity_version"] == str(first["validity"]), "lineage")
    xml = (area/adopted["input_manifest_ref"]).parent.joinpath("source.xml").read_bytes()
    for claim in result["claims"]:
        key, pos = claim["block_id"], claim["locator"]
        require(rows[key]["text"]==claim["quote"] and sha(claim["quote"].encode()) ==
                index[key]["text_hash"] == claim["quote_hash"]
                and sha(xml[pos["start"]:pos["end"]])==index[key]["fragment_hash"], "citation")
    return dict(collection=run, receipt=receipt, archive=digest, primaryCalls=len(calls), cache=False,
                primaryAttempts=[a["attemptId"] for a in jobs], blocks=len(rows), groups=len(cp["groups"]),
                candidates=sum(map(len,cp["rows"])), citations=[v["source"] for v in result["claims"]],
                review=result["semantic_review"], **evidence)


if __name__=="__main__":
    import sys
    print(json.dumps(audit(Path(sys.argv[1]),Path(sys.argv[2])),ensure_ascii=False))
