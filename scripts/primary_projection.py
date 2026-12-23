"""Master publication for 019. Requires the primary runtime and the secondary SDK on sys.path."""
from secondary.contracts import canonical, decode, digest, require, sha
from secondary.ingestion import BIND, ingest

from extract import table_rows
from filing import flat, tree, unpack
from verify_result import verify


def project(store, job, current, binding, folder, profile):
    sealed = prepare(store, job, current, binding, folder, profile)
    ingest(sealed, store.read)
    return sealed


def prepare(store, job, current, binding, folder, profile):
    """current is a master-owned snapshot, never supplied by the submitting worker."""
    require(current["stage"] == "PRIMARY" and current["status"] == "DONE"
            and current["is_current"] is True and current["validity"] == "VALID"
            and all(job[k] == current[k] for k in BIND[:5]), "NOT_ELIGIBLE")
    verify(binding, folder, current["input_hash"])
    descriptor = (folder / "artifact.json").read_bytes()
    require(sha(descriptor) == current["artifact_hash"], "WRONG_RESULT")
    manifest = decode((binding / "manifest.json").read_bytes())
    meta = manifest["metadata"]
    require(str(manifest["version"]) == current["version_id"] and meta["corp_code"] == current["corp_code"]
            and meta["rcept_no"] == current["receipt_no"], "WRONG_SOURCE")
    xml = unpack(meta, (binding / "source.zip").read_bytes())
    files = {"source.xml": xml, "artifact.json": descriptor, "current.json": canonical(current)}
    for name in ("reviewed.jsonl", "reviewed-index.json", "parts.json"):
        raw = (folder / name).read_bytes()
        require(sha(raw) == decode(descriptor)["files"][name], "WRONG_FILE")
        files[name] = raw
    root = "inputs/" + digest({name: sha(data) for name, data in files.items()})
    rows = reconstruct(root, files, job)
    body = b"".join(canonical(row) + b"\n" for row in rows)
    manifest = dict(schema="secondary-input-v1", input_stage="PRIMARY",
                    **{k: job[k] for k in BIND}, artifact_ref=root+"/blocks.jsonl",
                    artifact_hash=sha(body), scope=list(range(len(rows))), profile=profile,
                    route="GEMMA", allow_external=False)
    ref = root+"/"+digest(manifest)+".json"
    sealed = dict(job, input_hash=digest(manifest), input_manifest_ref=ref)
    objects = {root+"/"+name: data for name, data in files.items()}
    objects.update({ref: canonical(manifest), manifest["artifact_ref"]: body})
    for path, data in objects.items():
        store.put(path, data)
    return sealed


def reconstruct(root, files, job):
    xml = files["source.xml"]
    _, positions = tree(xml)
    nodes = {pos: node for node, pos in positions.items()}
    parts = decode(files["parts.json"])
    index = decode(files["reviewed-index.json"])
    output, seen, cache = [], set(), {}
    for line in files["reviewed.jsonl"].splitlines():
        row = decode(line)
        key = row["block_id"]
        require(key == f"{job['receipt_no']}:{row['id']}" and key in index and key not in seen
                and row["corp_code"] == job["corp_code"] and row["rcept_no"] == job["receipt_no"]
                and set(row["referenced_by"]) <= index.keys(), "BAD_SCOPE")
        seen.add(key)
        loc, part = index[key], parts[key]
        start, end = loc["start"], loc["end"]
        require(type(start) is type(end) is int and (start, end) in nodes, "BAD_RANGE")
        node = nodes[start, end]
        number, offset = part["row"], part["offset"]
        require(node.tag == part["element"] and type(number) is type(offset) is int
                and offset >= 0 and offset % 600 == 0, "BAD_PART")
        if node not in cache:
            require(node.tag in ("TABLE", "P", "TE", "TD", "TU"), "UNSUPPORTED_SOURCE")
            cache[node] = (sha(xml[start:end]), dict(table_rows(node)) if node.tag == "TABLE" else {0: flat(node)})
        fingerprint, values = cache[node]
        require(fingerprint == loc["fragment_hash"] and number in values
                and values[number][offset:offset+600] == row["text"]
                and sha(row["text"].encode()) == loc["text_hash"], "BAD_SOURCE")
        block = {k: row[k] for k in ("id", "corp_code", "rcept_no", "corp_name", "period", "section", "text")}
        block.update(version_id=job["version_id"], text_hash=loc["text_hash"],
                     locator=dict(path=root+"/source.xml", unit="UTF8_BYTE", start=start, end=end))
        output.append(block)
    require(seen and seen == index.keys(), "BAD_SCOPE")
    return output


def verify_projection(store, job, manifest, blocks):
    root = manifest["artifact_ref"].rpartition("/")[0]
    files = {name: store.read(root+"/"+name) for name in
             ("source.xml", "artifact.json", "current.json", "reviewed.jsonl", "reviewed-index.json", "parts.json")}
    require(root == "inputs/" + digest({name: sha(data) for name, data in files.items()}), "INPUT_CHANGED")
    require(canonical(reconstruct(root, files, job)) == canonical(list(blocks.values())), "BAD_SOURCE")
