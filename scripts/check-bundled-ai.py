"""End-to-end secondary acceptance on synthetic primary input and a temporary MySQL."""
import argparse
import json
import os
from pathlib import Path
import runpy
import sys

ROOT = Path(__file__).resolve().parents[1]
SDK = ROOT / "slave/secondary/src"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--models", type=Path, required=True)
    args = parser.parse_args()
    models = args.models.resolve(strict=True)
    if not (SDK / "secondary_ai/runtime.py").is_file():
        parser.error("Run git submodule update --init --recursive in the master checkout")
    sys.path.insert(0, str(SDK))
    from secondary.contracts import canonical
    from secondary_ai.download import assets
    from secondary_ai.runtime import model_profile
    for name, _, size, _ in assets():
        path = models / name
        if not path.is_file() or path.stat().st_size != size:
            parser.error(f"Run python -m secondary_ai.download --models ... first. Missing or incomplete {name}")
    isolated = runpy.run_path(str(ROOT / "scripts/isolated-mysql.py"))
    dest = isolated["synthetic"](
        "<SECTION-1><TITLE>Ⅱ. 사업의 내용</TITLE>"
        "<P>당사는 폐배터리에서 리튬을 회수하는 공정의 시험 생산을 시작했다.</P>"
        "<P>당사는 국내 완성차 업체와 재활용 소재 공급 계약을 체결했다.</P></SECTION-1>"
    )
    print(dest.name, "secondary real model", flush=True)
    (dest / "profile.json").write_bytes(canonical(model_profile()))
    env = {k: v for k, v in os.environ.items()
           if k not in ("DART_API_KEY", "HF_TOKEN", "SOL_API_KEY")
           and not k.startswith(("PRIMARY_", "STRATA_", "TRIAL_", "SECONDARY_"))}
    env.update(TRIAL_MODE="secondary", SECONDARY_CASE="accept", SECONDARY_PYTHON=sys.executable,
               SECONDARY_SDK=str(SDK), SECONDARY_MODELS=str(models),
               SECONDARY_LIVE="1", SECONDARY_BUNDLED="1")
    isolated["run"](dest, env)
    report = json.loads((dest / "secondary-check.json").read_bytes())
    if report.get("runtime") != "bundled" or not report.get("adopted") or report.get("live") is not True:
        raise RuntimeError("Missing real-model CP4 evidence")
    from secondary.contracts import sha
    artifact_hash = report["adopted"]["artifactHash"]
    raw = (dest / "secondary/vault" / artifact_hash).read_bytes()
    if sha(raw) != artifact_hash:
        raise RuntimeError("Unexpected CP4 artifact digest")
    candidate = json.loads(raw)
    stages = {entry["stage"] for entry in candidate["trace"] if entry["generated"] > 0}
    if not {"KEYWORDS", "GROUP", "GEMMA"} <= stages or not candidate["claims"]:
        raise RuntimeError("Synthetic filing did not exercise all generation steps")
    print("Real model stages", sorted(stages), "claims", len(candidate["claims"]), flush=True)
    print("SECONDARY CP4 ADOPTED", report["adopted"], flush=True)


if __name__ == "__main__":
    main()
