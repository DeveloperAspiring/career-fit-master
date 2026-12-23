"""Windows opt-in. One freshly collected filing, one disposable MySQL, two live workers."""
import argparse
import json
import os
from pathlib import Path
import runpy
import secrets
import socket
import subprocess
import sys
import threading
import time
import urllib.request

import psutil

ROOT = Path(__file__).resolve().parents[1]
MODEL = "qwen4-35b-a3b-ud-iq3_xxs"


def stop_owned(owned):
    targets = [p for p in owned if p.is_running()]
    for p in targets:
        try:
            p.terminate()
        except psutil.NoSuchProcess:
            pass
    _, alive = psutil.wait_procs(targets, timeout=15)
    if alive:
        raise RuntimeError("Dedicated Strata instance did not stop")


def main():
    parser = argparse.ArgumentParser()
    for arg in ("storage", "receipt", "stock", "kind", "period", "trunk_sha256"):
        parser.add_argument(arg)
    parser.add_argument("--profile", type=Path, required=True)
    parser.add_argument("--models", type=Path, required=True)
    parser.add_argument("--lab", type=Path, default=Path(sys.executable).resolve().parents[2])
    parser.add_argument("--sdk", type=Path, default=ROOT/"slave/secondary/src")
    args = parser.parse_args()
    lab, sdk, models = (p.resolve(strict=True) for p in (args.lab,args.sdk,args.models))
    sys.path.insert(0, str(sdk))
    from secondary_local import fingerprint
    from secondary.contracts import canonical
    profile = json.loads(args.profile.read_bytes())["profile"]
    profile["rules"] = fingerprint([*(sdk/"secondary").glob("*.py"), ROOT/"scripts/secondary_local.py"])
    trial = runpy.run_path(str(ROOT/"scripts/isolated-mysql.py"))
    root = trial["prepare"](Path(args.storage), args.receipt, args.stock, args.kind, args.period,
                            MODEL, args.trunk_sha256)
    (root/"profile.json").write_bytes(canonical(profile))
    tool = lab/"runs/strata-control"
    if not (tool/"verified").is_file() or not (models/"strata/models/qwen4-35b-a3b/trunk40-UD-IQ3_XXS.gguf").is_file():
        raise RuntimeError("Local installation required")
    with socket.socket() as probe:
        probe.bind(("127.0.0.1",0))
        port = str(probe.getsockname()[1])
    inherited = {k:v for k,v in os.environ.items() if k not in ("DART_API_KEY","HF_TOKEN","SOL_API_KEY")
                 and not k.startswith(("PRIMARY_", "STRATA_", "TRIAL_", "SECONDARY_", "ANTHROPIC_"))}
    token = secrets.token_hex(32)
    engine = subprocess.Popen([tool/"python/python.exe","-B","-X","utf8",tool/"strata.py",
            "launch","--no-tui","--yes","--family","qwen4-35b-a3b","--data-dir",models/"strata",
            "--context","16k","--vision","off","--parallel","1","--effort","off","--tune","skip",
            "--drafting","off","--mtp","off","--access","local","--port",port,
            "--api-key-env","STRATA_API_KEY","--model","UD-IQ3_XXS"],cwd=tool,
            env=dict(inherited, STRATA_API_KEY=token, PYTHONUTF8="1", HF_HUB_OFFLINE="1"),
            stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.STDOUT)
    owner = psutil.Process(engine.pid)
    owned = {owner}
    done = threading.Event()
    def release():
        while not done.wait(.3):
            if (root/"primary-ready").exists():
                stop_owned(owned)
                (root/"engine-stopped").touch(exist_ok=False)
                print("primary adopted, dedicated server stopped", flush=True)
                return
    try:
        url = "http://127.0.0.1:"+port+"/v1/models"
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        request = urllib.request.Request(url, headers={"Authorization":"Bearer "+token})
        for _ in range(600):
            if owner.is_running():
                owned.update(owner.children(recursive=True))
            try:
                with opener.open(request,timeout=2) as response:
                    ids = [v["id"] for v in json.load(response)["data"]]
                if MODEL not in ids:
                    raise RuntimeError("Unexpected model")
                if not any(c.laddr.port == int(port) and c.status == psutil.CONN_LISTEN
                           for p in owned if p.is_running() for c in p.net_connections(kind="tcp")):
                    raise RuntimeError("Port owner mismatch")
                break
            except (OSError,TimeoutError):
                if not any(p.is_running() for p in owned):
                    raise RuntimeError("Local server exited") from None
                time.sleep(1)
        else:
            raise RuntimeError("Server timeout")
        print("dedicated Qwen4 ready", flush=True)
        threading.Thread(target=release,daemon=True).start()
        trial["run"](root,dict(inherited, TRIAL_MODE="secondary", SECONDARY_CASE="full-live",
            SECONDARY_PYTHON=sys.executable, SECONDARY_SDK=str(sdk), SECONDARY_LAB=str(lab),
            SECONDARY_MODELS=str(models), SECONDARY_LIVE="1", STRATA_PORT=port, STRATA_API_KEY=token,
            STRATA_MODEL=MODEL, PRIMARY_WEIGHTS_HASH=args.trunk_sha256,
            PRIMARY_ENABLE_MODEL="1", PRIMARY_DISABLE_CACHE="1"))
        from audit_live import audit
        report = audit(root,Path(args.storage))
        (root/"live-audit.json").write_bytes(canonical(report))
        print("verified", len(report["citations"]), "citations", flush=True)
    finally:
        done.set()
        stop_owned(owned)


if __name__ == "__main__":
    main()
