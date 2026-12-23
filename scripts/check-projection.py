"""Exercise a real CP3 producer and the separate 019 reader. Only temporary synthetic inputs."""
import sys
import json
import subprocess
from concurrent.futures import ThreadPoolExecutor
import tempfile
import runpy
from pathlib import Path
from shutil import copytree
from unittest import TestCase, main

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT/"slave/primary"), str(ROOT/"slave/secondary/src")]
from primary_projection import project, verify_projection
from secondary.checkpoint import Store
from secondary.ingestion import PROFILE, ingest
from test_worker import binding, execute, receipt, wire
from primary_io import sha


checked_generation = runpy.run_path(str(ROOT/"scripts/check-secondary.py"))["checked_generation"]


class ProjectionTest(TestCase):
    def test_extra_claims_are_retried_not_sliced(self):
        prompt = "[3] 사과\n[9] 배"
        records = []
        responses = iter(["[3] A\n[9] B\n[3] C", "[8] D", "[9] E"])

        def generate(text, limit):
            return {"answer": next(responses), "generated": 8, "capped": False}

        result = checked_generation("GROUP", prompt, 208, generate, len, records.append)
        self.assertEqual("[9] E", result["answer"])
        self.assertEqual(["TOO_MANY_CLAIMS", "BAD_CITATION", None], [v["failure"] for v in records])
        self.assertEqual(3, len(set(v["prompt_hash"] for v in records)))

    def test_stop_after_three_attempts_and_keep_context_bound(self):
        calls = []
        def invalid(text, limit):
            calls.append(text)
            return {"answer": "[1] 예시", "generated": limit, "capped": True}

        with self.assertRaisesRegex(ValueError, "TRUNCATED"):
            checked_generation("GEMMA", "[1] 본문", 320, invalid, len, lambda _: None)
        self.assertEqual(3, len(calls))
        with self.assertRaisesRegex(ValueError, "CONTEXT_LIMIT"):
            checked_generation("GROUP", "[1] 본문", 208, invalid, lambda _: 8192, lambda _: None)
        self.assertEqual(3, len(calls))

    def test_bound_rows_split_and_tamper(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            text = "가🙂 & 나" * 150
            body = ("<TITLE>Ⅱ. 사업의 내용</TITLE><P>" + text +
                    "</P><TABLE><TR><TH>항목</TH></TR><TR><TD>사과</TD></TR>"
                    "<TR><TD>배</TD></TR></TABLE>")
            raw = binding(root, body)
            assignment = wire.decode(raw)
            self.assertEqual("SUBMIT", execute(raw, root, 5, receipt, checkpoints=True))
            folder = next(root.rglob("reviewed.jsonl")).parent
            artifact = sha((folder/"artifact.json").read_bytes())
            vault = copytree(folder, root/artifact)
            inputs = root/"bindings"/assignment["manifestId"]
            identity = dict(version_id="2", corp_code="00000123", receipt_no="20260814999999",
                            input_result_id="7", input_validity_version="1")
            snapshot = dict(identity, stage="PRIMARY", status="DONE", is_current=True, validity="VALID",
                            input_hash=assignment["inputHash"], artifact_hash=artifact)
            end = "2030-01-01T00:00:00.000000Z"
            job = dict(identity, schema="secondary-assignment-v1", stage="SECONDARY", worker_id="2",
                       task_id="9", attempt_id="12", lease_epoch="1", release_id="2", policy_version="v1",
                       accept_by=end, lease_until=end, run_until=end, resume=None)
            store = Store(root)
            profile = dict.fromkeys(PROFILE, "f"*64)
            sealed = project(store, job, snapshot, inputs, vault, profile)
            # Concurrent master processes must converge on a single immutable CP0.
            copytree(vault, root/"vault"/artifact)
            (root/"secondary").mkdir()
            request = json.dumps(dict(current=snapshot, binding=inputs.name, release="2",
                                      policy="v1", profile=profile)).encode()

            def publish(_):
                return subprocess.check_output(
                    [sys.executable, "-E", "-s", "-B", str(ROOT/"scripts/secondary_host.py"),
                     "seal", str(ROOT/"slave/secondary/src"), str(root)], input=request
                ).decode().strip()

            with ThreadPoolExecutor(4) as pool:
                self.assertEqual(list(pool.map(publish, range(4))), [sealed["input_hash"]]*4)
            plan = root/"secondary/plans"/(sealed["input_hash"]+".json")
            self.assertEqual(json.loads(plan.read_bytes())["input_hash"], sealed["input_hash"])
            manifest, blocks = ingest(sealed, store.read)
            verify_projection(store, sealed, manifest, blocks)
            self.assertEqual([text[:600], text[600:], "항목 / 사과", "항목 / 배"],
                             [b["text"] for b in blocks.values()])
            for key, value in [("input_validity_version", "3"), ("is_current", False),
                               ("artifact_hash", "a"*64), ("status", "VERIFYING")]:
                with self.assertRaises(ValueError):
                    project(store, job, dict(snapshot, **{key:value}), inputs, vault, profile)
            for name in ("parts.json", "source.xml", "reviewed-index.json", "reviewed.jsonl", "artifact.json"):
                path = store.path(manifest["artifact_ref"]).with_name(name)
                saved = path.read_bytes()
                path.write_bytes(saved+b" ")
                with self.assertRaises(ValueError):
                    verify_projection(store, sealed, manifest, blocks)
                path.write_bytes(saved)


if __name__ == "__main__":
    main()
