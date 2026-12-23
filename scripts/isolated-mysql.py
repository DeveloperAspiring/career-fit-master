"""Opt-in Windows acceptance run. Never use the machine's configured MySQL service."""
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess as sp
import tempfile
import time
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
BIN = Path(os.environ["ProgramFiles"]) / "MySQL/MySQL Server 8.0/bin"


def run(root, env, network_trial=None):
    with tempfile.TemporaryDirectory(prefix="mysql-", dir=root) as tmp:
        home = Path(tmp)
        data = home/"data"
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        if port in (3306, 33060):
            raise RuntimeError("Reserved port")
        server = [str(BIN/"mysqld.exe"), "--no-defaults", "--basedir="+str(BIN.parent),
                  "--datadir="+str(data), "--mysqlx=OFF", "--skip-log-bin",
                  "--innodb-buffer-pool-size=64M", "--local-infile=0", "--secure-file-priv=NULL"]
        sp.run([*server, "--initialize-insecure"], check=True, timeout=120)
        password = secrets.token_hex(32)
        name = "dart_test_" + uuid4().hex
        boot = home/"startup.sql"
        boot.write_text("ALTER USER 'root'@'localhost' IDENTIFIED BY '"+password+"';\n"
                        "CREATE DATABASE "+name+" CHARACTER SET utf8mb4;\n"
                        "CREATE USER 'trial'@'localhost' IDENTIFIED BY '"+password+"';\n"
                        "GRANT SELECT, INSERT, UPDATE ON "+name+".* TO 'trial'@'localhost';\n", encoding="ascii")
        proc = sp.Popen([*server, "--bind-address=127.0.0.1", "--port="+str(port),
                         "--init-file="+str(boot), "--default-time-zone=+00:00"])
        args = ["--no-defaults", "--protocol=TCP", "--host=127.0.0.1", "--port="+str(port),
                "--connect-timeout=3", "--user=root"]
        client = dict(os.environ, MYSQL_PWD=password)
        connected = False
        try:
            for _ in range(120):
                if proc.poll() is not None:
                    raise RuntimeError("Temporary startup failed")
                check = sp.run([BIN/"mysql.exe", *args, "-Nse", "SELECT @@datadir", name],
                               env=client, capture_output=True, timeout=8)
                if check.returncode == 0:
                    if not data.samefile(check.stdout.decode().strip()):
                        raise RuntimeError("Unexpected MySQL instance")
                    connected = True
                    break
                time.sleep(.5)
            if not connected:
                raise TimeoutError("Temporary MySQL")
            boot.unlink()
            sp.run([BIN/"mysql.exe", *args, "--default-character-set=utf8mb4", name],
                   env=client, input=(ROOT/"database/schema.sql").read_bytes(), check=True, timeout=90)
            print("temporary MySQL ready", flush=True)
            if network_trial is not None:
                return network_trial(name, port, password)
            sp.run([str(ROOT/"mvnw.cmd"), "-o", "-B", "-ntp", "-pl", "master", "-am", "test",
                    "-Dtest=IsolatedMysqlIT", "-Dsurefire.failIfNoSpecifiedTests=false", "-q"],
                   cwd=ROOT, check=True, timeout=3300 if env.get("TRIAL_MODE")=="secondary" else 1200,
                   env=dict(env, TRIAL_DB=name, TRIAL_PORT=str(port), TRIAL_PASSWORD=password,
                            TRIAL_ROOT=str(root)))
            marker = "blocked.ok" if env.get("TRIAL_MODE") == "block" else "snapshot.json"
            if not (root/marker).is_file():
                raise RuntimeError("No adoption")
        finally:
            try:
                if connected and proc.poll() is None:
                    sp.run([BIN/"mysqladmin.exe", *args, "shutdown"], env=client, timeout=30)
                    proc.wait(timeout=20)
            finally:
                if proc.poll() is None:
                    proc.terminate()
                    proc.wait(timeout=30)
            print("temporary MySQL stopped", flush=True)


def prepare(storage, receipt, stock, kind, period, model, weights):
    state = json.loads((storage/"state.json").read_bytes())
    report = state["reports"][receipt]
    if report["status"] != "VALID" or report["change"] != "ORIGINAL":
        raise ValueError("Only valid original filings in this test")
    batch = next(b for b in state["batches"].values() if b["state"] == "COMPLETE"
                 and b["items"].get(receipt, {}).get("contentHash") == report["current"])
    item = batch["items"][receipt]
    notice = item["notice"]
    if item["state"] != "ACQUIRED" or notice["corp"] != report["corp"] or notice["receipt"] != receipt:
        raise ValueError("Inconsistent collection")
    import hashlib
    digest = lambda b: hashlib.sha256(b).hexdigest()
    archive = next(storage.rglob(item["archiveHash"]+".zip")).read_bytes()
    if digest(archive) != item["archiveHash"]:
        raise ValueError("Invalid archive")
    root = ROOT/"runs"/("trial-"+uuid4().hex)
    identity = str(uuid4())
    target = root/"bindings"/identity
    target.mkdir(parents=True)
    rules = b'{"rules":{}}'
    meta = dict(corp_code=report["corp"], corp_name=batch["issuer"]["name"], stock_code=stock,
                rcept_no=receipt, rcept_dt=notice["date"].replace("-",""), period=period,
                report_nm=notice["title"], kind=kind, archive_hash=item["archiveHash"],
                content_hash=item["contentHash"])
    manifest = dict(metadata=meta, parser="toc-utf8-v1", format="primary-v1", version=1,
                    rights=1, release=1, policy="v1", first=None, prior=None, bundle=digest(rules),
                    model=model, weights=weights)
    (target/"source.zip").write_bytes(archive)
    (target/"rules.json").write_bytes(rules)
    (target/"manifest.json").write_text(json.dumps(manifest, sort_keys=True), encoding="utf8")
    print(root.name, flush=True)
    return root


def synthetic(body=None):
    import sys
    sys.path.insert(0, str(ROOT/"slave/primary"))
    from test_worker import binding
    root = ROOT/"runs"/("trial-"+uuid4().hex)
    if body is None:
        binding(root)
    else:
        binding(root, body=body)
    path, = root.glob("bindings/*/manifest.json")
    data = json.loads(path.read_bytes())
    data["version"] = 1
    path.write_text(json.dumps(data, sort_keys=True), encoding="utf8")
    return root


if __name__ == "__main__":
    import argparse
    import sys
    if sys.argv[1:] == ["--synthetic"]:
        run(synthetic(), {k:v for k,v in os.environ.items()
                         if k not in ("DART_API_KEY","HF_TOKEN") and not k.startswith(("STRATA_", "PRIMARY_"))})
        sys.exit(0)
    parser = argparse.ArgumentParser()
    for arg in ["storage", "receipt", "stock", "kind", "period"]:
        parser.add_argument(arg)
    args = parser.parse_args()
    if os.environ.get("PRIMARY_ENABLE_MODEL") != "1":
        parser.error("Enable the local model explicitly")
    root = prepare(Path(args.storage), args.receipt, args.stock, args.kind, args.period,
                   os.environ["STRATA_MODEL"], os.environ["PRIMARY_WEIGHTS_HASH"])
    run(root, {k:v for k,v in os.environ.items() if k not in ("DART_API_KEY", "HF_TOKEN")})
