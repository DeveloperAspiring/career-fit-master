"""Provision an installation, enqueue approved inputs and launch the Java master."""
import argparse
from hashlib import sha256
import ipaddress
import json
import os
from pathlib import Path
import runpy
import secrets
import subprocess as sp
import sys
import time
from uuid import UUID, uuid4

ROOT = Path(__file__).resolve().parents[1]
JAR = ROOT / "master/target/master-0.1.0-SNAPSHOT.jar"
sys.path.insert(0, str(ROOT/"slave/secondary/src"))


def write(path, doc):
    with path.open("x", encoding="utf-8") as f:
        json.dump(doc, f, indent=2, ensure_ascii=True)


def rotate(config, stage):
    """Offline maintenance. Replace the selected node and keep other credentials intact."""
    settings = json.loads((config/"server.json").read_bytes())
    cert = sp.check_output(["keytool", "-exportcert", "-rfc", "-alias", "master", "-storetype", "PKCS12",
                            "-keystore", str(config/"server.p12"), "-storepass:env", "DART_STORE_PASS"],
                           env=dict(os.environ, DART_STORE_PASS=settings["password"])).decode("ascii")
    key = str(uuid4())
    token = secrets.token_bytes(32)
    worker, = [item for item in settings["workers"] if item["stage"] == stage]
    worker.update(key=key, digest=sha256(token).hexdigest())
    client = dict(host=settings["bind"], port=settings["port"], key=key, stage=stage,
                  token=token.hex(), certificate=cert)
    for name, doc in (("server.json", settings), (stage.lower()+".json", client)):
        path = config/(name+"."+key+".new")
        write(path, doc)
        path.replace(config/name)
    print("Replaced", stage, "identity. Transfer only the corresponding client JSON.")


def profile(config):
    from secondary_ai.runtime import model_profile
    doc = model_profile()
    raw = json.dumps(doc, sort_keys=True, separators=(",", ":")).encode()
    print("SECONDARY_PROFILE", sha256(raw).hexdigest())
    (config/"profile.json").write_bytes(raw)


def init(config, host, port):
    address = ipaddress.ip_address(host)
    if address.is_unspecified or address.is_multicast or address.version != 4 or not 1024 <= port <= 65535:
        raise ValueError("Use a specific IPv4 address of this master and port 1024..65535")
    config.mkdir(exist_ok=False, parents=True, mode=0o700)
    password = secrets.token_hex(32)
    args = ["keytool", "-keystore", str(config/"server.p12"), "-alias", "master",
            "-storetype", "PKCS12", "-storepass:env", "DART_STORE_PASS"]
    env = dict(os.environ, DART_STORE_PASS=password)
    sp.run([*args, "-genkeypair", "-keyalg", "RSA", "-keysize", "3072", "-validity", "365",
            "-dname", "CN=CareerFitMaster", "-ext", "SAN=IP:"+host, "-ext", "EKU=serverAuth"],
           env=env, check=True)
    cert = sp.check_output([*args, "-exportcert", "-rfc"], env=env).decode("ascii")
    server = dict(bind=host, port=port, password=password, workers=[])
    for stage in ("PRIMARY", "SECONDARY"):
        token = secrets.token_bytes(32)
        key = str(uuid4())
        server["workers"].append(dict(key=key, stage=stage, digest=sha256(token).hexdigest()))
        write(config/(stage.lower()+".json"), dict(host=host, port=port, stage=stage, key=key,
                                                  token=token.hex(), certificate=cert))
    write(config/"server.json", server)
    profile(config)
    print("Provisioned", config, flush=True)


def command(config):
    if not JAR.is_file():
        raise FileNotFoundError("Build master with mvnw.cmd clean verify first")
    return ["java", "-jar", str(JAR), "--network", str(config.resolve())]


def environment(root):
    env = {k: v for k, v in os.environ.items() if k not in ("DART_API_KEY", "HF_TOKEN",
           "SOL_API_KEY", "MYSQL_PWD") and not k.startswith(("STRATA_", "PRIMARY_", "TRIAL_"))}
    env.update(DART_ROOT=str(root.resolve()), DART_PYTHON=sys.executable)
    env.setdefault("DART_DB_PORT", "3306")
    return env


def submit(root, identifier):
    marker = root / "queue" / (str(UUID(identifier))+".ready")
    binding = root / "bindings" / str(UUID(identifier))
    for item in ("manifest.json", "rules.json", "source.zip"):
        if not (binding/item).is_file():
            raise ValueError(f"Missing {item}")
    marker.parent.mkdir(exist_ok=True, parents=True)
    marker.touch(exist_ok=False)


def trial(config, callback):
    """Synthetic input and SQL are confined to a freshly initialized test instance."""
    isolated = runpy.run_path(str(ROOT/"scripts/isolated-mysql.py"))
    root = isolated["synthetic"](
        "<SECTION-1><TITLE>Ⅱ. 사업의 내용</TITLE>"
        "<P>당사는 폐배터리에서 리튬을 회수하는 공정의 시험 생산을 시작했다.</P>"
        "<P>당사는 국내 완성차 업체와 재활용 소재 공급 계약을 체결했다.</P></SECTION-1>")
    manifest, = root.glob("bindings/*/manifest.json")
    doc = json.loads(manifest.read_bytes())
    meta = doc["metadata"]
    digest = sha256((config/"profile.json").read_bytes()).hexdigest()
    print("TEMPORARY DEMO", root.name, flush=True)

    def start(database, port, password):
        env = environment(root)
        env.update(DART_DB_NAME=database, DART_DB_PORT=str(port), DART_DB_USER="trial",
                   DART_DB_PASSWORD=password)
        mysql = [str(isolated["BIN"]/"mysql.exe"), "--no-defaults", "--protocol=TCP",
                 "--host=127.0.0.1", "--port="+str(port), "--user=trial", "--default-character-set=utf8mb4",
                 "-N", "-B", database]

        def query(sql):
            return sp.check_output(mysql, input=sql.encode(), env=dict(os.environ, MYSQL_PWD=password)).decode().strip()

        # All identifiers come from the fixed synthetic generator above, never user input.
        query(f"""
          INSERT INTO dart_report(corp_code,receipt_no,report_name,kind,change_type,state,updated_at)
          VALUES('{meta["corp_code"]}','{meta["rcept_no"]}','demo','A002','ORIGINAL','PENDING',UTC_TIMESTAMP(6));
          INSERT INTO dart_document_version(corp_code,report_id,content_hash,archive_hash,original_ref,
             rights_state,rights_version,rights_ref,rights_scope,rights_checked_at,created_at)
          VALUES('{meta["corp_code"]}',1,UNHEX('{meta["content_hash"]}'),UNHEX('{meta["archive_hash"]}'),
             '{manifest.parent.name}','ALLOWED',1,'TEST_ONLY',
             JSON_OBJECT('PRIMARY',CAST('true' AS JSON),'SECONDARY',CAST('true' AS JSON)),
             UTC_TIMESTAMP(6),UTC_TIMESTAMP(6));
          UPDATE dart_report SET current_version_id=1,state='VALID' WHERE id=1;
          INSERT INTO dart_rule_release(stage,bundle_hash,bundle_ref,status,created_at,released_at) VALUES
          ('PRIMARY',UNHEX('{doc["bundle"]}'),'rules.json','ACTIVE',UTC_TIMESTAMP(6),UTC_TIMESTAMP(6)),
          ('SECONDARY',UNHEX('{digest}'),'profile.json','ACTIVE',UTC_TIMESTAMP(6),UTC_TIMESTAMP(6));
        """)
        submit(root, manifest.parent.name)
        callback(root, env, query)
    isolated["run"](root, {}, network_trial=start)


def launch(config, env):
    args = command(config)
    while True:
        process = sp.Popen(args, cwd=ROOT, env=env)
        try:
            code = process.wait()
        finally:
            if process.poll() is None:
                process.terminate()
                process.wait(15)
        if code == 0:
            return
        print("MASTER EXIT", code, "retry in 15 seconds", flush=True)
        time.sleep(15)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", type=Path, default=ROOT/".credentials/network")
    parser.add_argument("--root", type=Path, default=ROOT/"runs/network")
    sub = parser.add_subparsers(dest="action", required=True)
    setup = sub.add_parser("init")
    setup.add_argument("--host", required=True)
    setup.add_argument("--port", type=int, default=9443)
    sub.add_parser("serve")
    sub.add_parser("demo")
    sub.add_parser("profile")
    sub.add_parser("rotate").add_argument("stage", choices=["PRIMARY", "SECONDARY"])
    sub.add_parser("enqueue").add_argument("manifest_id")
    args = parser.parse_args()
    if args.action == "init":
        init(args.config, args.host, args.port)
    elif args.action == "rotate":
        rotate(args.config, args.stage)
    elif args.action == "profile":
        profile(args.config)
    elif args.action == "enqueue":
        submit(args.root, args.manifest_id)
    elif args.action == "demo":
        trial(args.config, lambda root, env, query: launch(args.config, env))
    else:
        if not all(os.environ.get(key) for key in ("DART_DB_NAME", "DART_DB_USER", "DART_DB_PASSWORD")):
            parser.error("Set DART_DB_NAME, DART_DB_USER, DART_DB_PASSWORD")
        args.root.mkdir(parents=True, exist_ok=True)
        launch(args.config, environment(args.root))


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("Stopped")
