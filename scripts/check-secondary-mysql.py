"""Repeat a reviewed local filing on a fresh loopback-only MySQL instance."""
import argparse
import json
import os
from pathlib import Path
import runpy
import shutil
import sys
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("trial", type=Path)
    parser.add_argument("--sdk", type=Path, default=ROOT/"slave/secondary/src")
    parser.add_argument("--lab", type=Path, default=Path(sys.executable).resolve().parents[2])
    parser.add_argument("--models", type=Path)
    parser.add_argument("--live-profile", type=Path)
    parser.add_argument("--case", choices=["accept", "revoke", "race", "withdraw", "scope", "resume", "expire", "contend"], default="accept")
    args = parser.parse_args()
    source = args.trial.resolve(strict=True)
    sdk = args.sdk.resolve(strict=True)
    lab = args.lab.resolve(strict=True)
    sys.path.insert(0, str(sdk))
    from secondary.contracts import canonical, digest
    from secondary.ingestion import PROFILE
    from secondary_local import fingerprint
    profile = {k: digest(k) for k in PROFILE}
    models = (args.models or lab/"models").resolve()
    if args.live_profile:
        if args.case != "accept":
            parser.error("Fault injection uses a scripted model")
        if not (models/"memory/memory.pt").is_file() or not list((models/"encoder").glob("*.safetensors")):
            parser.error("Set --models to an installed model directory")
        profile = json.loads(args.live_profile.read_bytes())["profile"]
        profile["rules"] = fingerprint([*(sdk/"secondary").glob("*.py"), ROOT/"scripts/secondary_local.py"])
    dest = ROOT/"runs"/("trial-"+uuid4().hex)
    print(dest.name, args.case, "live" if args.live_profile else "scripted", flush=True)
    shutil.copytree(source/"bindings", dest/"bindings")
    cache = Path("attempts/1/1/cache")
    shutil.copytree(source/cache, dest/cache)
    (dest/"profile.json").write_bytes(canonical(profile))
    env = {k:v for k,v in os.environ.items() if k not in ("DART_API_KEY","HF_TOKEN","SOL_API_KEY")
           and not k.startswith(("PRIMARY_", "STRATA_", "TRIAL_", "SECONDARY_"))}
    env.update(TRIAL_MODE="secondary", SECONDARY_CASE=args.case, SECONDARY_PYTHON=sys.executable,
               SECONDARY_SDK=str(sdk), SECONDARY_LAB=str(lab), SECONDARY_MODELS=str(models), SECONDARY_LIVE=str(int(bool(args.live_profile))))
    runpy.run_path(str(ROOT/"scripts/isolated-mysql.py"))["run"](dest,env)
    print((dest/"secondary-check.json").read_text(encoding="utf-8"), flush=True)


if __name__ == "__main__":
    main()
