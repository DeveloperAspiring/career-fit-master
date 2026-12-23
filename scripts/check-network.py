"""Real TLS, Java, two Python nodes and disposable MySQL. No shared worker data folders."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import socket
import ssl
import struct
import subprocess as sp
import sys
import tempfile
import shutil
import time

from network import ROOT, command, init, trial


def deny_bad_credentials(config):
    settings = json.loads((config/"primary.json").read_bytes())
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.load_verify_locations(cadata=settings["certificate"])
    for stage, token in [("SECONDARY", settings["token"]), ("PRIMARY", "00"*32)]:
        with socket.create_connection(("127.0.0.1", settings["port"]), timeout=10) as sock:
            with context.wrap_socket(sock, server_hostname="127.0.0.1") as tls:
                hello = json.dumps(dict(protocol="DART/1", key=settings["key"], token=token, stage=stage)).encode()
                tls.sendall(struct.pack(">I", len(hello))+hello)
                if tls.recv(1):
                    raise AssertionError("Unauthorized worker accepted")
    print("Role and credential mismatch rejected", flush=True)


def stop(proc):
    if proc.poll() is None:
        # On Windows, the venv launcher can own another interpreter with an open CWD.
        if os.name == "nt":
            sp.run(["taskkill.exe", "/T", "/F", "/PID", str(proc.pid)], capture_output=True, timeout=15)
        if proc.poll() is None:
            proc.terminate()
    proc.wait(20)


def check(args, config, root, env, query):
    logs = {}
    children = []

    def spawn(name, cmd, cwd, variables):
        logs[name] = root/(name+".log")
        with logs[name].open("ab") as out:
            proc = sp.Popen(cmd, env=variables, cwd=cwd, stdout=out, stderr=sp.STDOUT)
        children.append(proc)
        return proc

    def wait(name, text, count=1, seconds=90):
        end = time.monotonic()+seconds
        while time.monotonic() < end:
            if logs[name].read_bytes().count(text.encode()) >= count:
                return
            if any(p.poll() is not None for p in children):
                break
            time.sleep(1)
        raise AssertionError("Check "+str(logs[name])+" for "+text)

    client_env = {k:v for k,v in env.items() if not k.startswith(("DART_", "TRIAL_", "MYSQL_", "STRATA_", "PRIMARY_"))}
    client_env.update(PYTHONNOUSERSITE="1", PYTHONUTF8="1")
    client_env.pop("PYTHONPATH", None)
    try:
        master = spawn("master", command(config), ROOT, env)
        wait("master", "LISTENING")
        deny_bad_credentials(config)
        for name, repo in (("primary", args.primary), ("secondary", args.secondary)):
            work = config.parent/name
            work.mkdir()
            key = work/(name+".json")
            key.write_bytes((config/key.name).read_bytes())
            cmd = [sys.executable, "-B", "-u", str(repo/"network_worker.py"),
                   "--config", str(key), "--work", str(work/"leases")]
            if name == "secondary":
                cmd += ["--models", str(args.models)]
            elif args.fault:
                cmd = [sys.executable, "-B", "-u", str(ROOT/"scripts/test-link-loss.py"),
                       str(repo), str(key), str(work/"leases")]
            spawn(name, cmd, work, client_env)
        wait("master", "PRIMARY CP4 ADOPTED", seconds=180)
        print("PRIMARY CP4 ADOPTED", flush=True)
        wait("master", "SECONDARY ACCEPT ACCEPTED", seconds=120)
        print("SECONDARY accepted over TLS", flush=True)
        wait("master", "SECONDARY CP4 ADOPTED", seconds=2700)
        for name in ("primary", "secondary"):
            wait(name, "SUBMIT ACCEPTED")
        if args.fault:
            if query("SELECT COUNT(*) FROM dart_refinement_attempt WHERE stage='PRIMARY' AND state='TIMED_OUT' AND reason_code='LINK_LOST'") != "1":
                raise AssertionError("No crash recovery")
            if query("SELECT COUNT(*) FROM dart_refinement_attempt WHERE stage='PRIMARY' AND state='SUCCEEDED' AND resume_checkpoint_id IS NOT NULL") != "1":
                raise AssertionError("No CP2 resume")
        count = query("""SELECT COUNT(*) FROM dart_refinement_task t JOIN dart_refinement_result r ON r.task_id=t.id
                         WHERE t.status='DONE' AND t.is_current=1 AND r.validity='VALID'""")
        if count != "2":
            raise AssertionError("Wrong adoption count")
        digest = query("""SELECT LOWER(HEX(s.result_hash)) FROM dart_refinement_result s
                        JOIN dart_refinement_task t ON t.id=s.task_id
                        JOIN dart_refinement_result p ON p.id=t.input_result_id
                        WHERE s.stage='SECONDARY' AND p.stage='PRIMARY'
                          AND p.validity_version=t.input_validity_version""")
        raw = (root/"secondary/vault"/digest).read_bytes()
        result = json.loads(raw)
        stages = {row["stage"] for row in result["trace"] if row["generated"]>0}
        if sha256(raw).hexdigest()!=digest or not result["claims"] or not {"KEYWORDS","GROUP","GEMMA"} <= stages:
            raise AssertionError("Invalid real secondary generation")
        print("SECONDARY CP4 ADOPTED", digest, len(result["claims"]), flush=True)
        stop(master)
        children.remove(master)
        spawn("restart", command(config), ROOT, env)
        for node in ("PRIMARY", "SECONDARY"):
            wait("restart", node+" ONLINE")
        time.sleep(13)
        if query("SELECT COUNT(*) FROM dart_worker_node WHERE availability='AVAILABLE' AND heartbeat_at>TIMESTAMPADD(SECOND,-12,UTC_TIMESTAMP(6))")!="2":
            raise AssertionError("Missing heartbeats")
        if query("SELECT COUNT(*) FROM dart_refinement_result")!="2":
            raise AssertionError("Duplicate CP4")
        print("RESTART and idle heartbeat OK", flush=True)
    finally:
        for proc in reversed(children):
            stop(proc)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--models", type=Path, required=True)
    parser.add_argument("--primary", type=Path, default=ROOT/"slave/primary")
    parser.add_argument("--secondary", type=Path, default=ROOT/"slave/secondary")
    parser.add_argument("--fault", action="store_true")
    args = parser.parse_args()
    for attr in ("models", "primary", "secondary"):
        setattr(args, attr, getattr(args, attr).resolve(strict=True))
    tmp = Path(tempfile.mkdtemp(prefix="dart-tls-"))
    try:
        config = tmp/"master"
        with socket.socket() as s:
            s.bind(("127.0.0.1",0))
            port = s.getsockname()[1]
        init(config, "127.0.0.1", port)
        trial(config, lambda *parameters: check(args, config, *parameters))
    finally:
        for retry in range(20):
            try:
                shutil.rmtree(tmp)
                break
            except PermissionError:
                if retry == 19:
                    raise
                time.sleep(.5)


if __name__ == "__main__":
    main()
