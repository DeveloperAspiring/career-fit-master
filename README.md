# Career Fit · DART 공통 마스터

MySQL에서 원문·선행 결과의 효력을 확인해 1차와 2차 작업을 각각 배정한다. 마스터가 임대 회수, CP2 재개, CP3 후보 검증, CP4 채택과 종속 결과 차단을 관리한다.

## 세 PC에서 상시 실행하기

마스터 PC만 MySQL과 인증서 개인키를 보유한다. 1차와 2차는 마스터의 TLS 포트로 각각 접속해 작업을 기다린다. 두 슬레이브 사이의 연결이나 공유 드라이브는 필요 없다. 각 명령은 Windows PowerShell에서 실행한다. 모든 PC의 시각을 동기화한다.

| PC | 준비 | 상시 실행 명령 |
|---|---|---|
| A 공통 마스터 | JDK 21, Git, Python 3.12 x64, MySQL 8.0 | `.\.venv\Scripts\python.exe -B -u scripts/network.py serve` |
| B 1차 | [1차 저장소](https://github.com/DeveloperAspiring/career-fit-first-stage-preprocessing), Python 3.12, primary.json | `python -B -u network_worker.py` |
| C 2차 | [2차 저장소](https://github.com/DeveloperAspiring/career-fit-second-stage-preprocessing), CUDA 환경과 모델, secondary.json | `.\.venv\Scripts\python.exe -B -u network_worker.py --models .\models` |

### A. 최초 설치 및 접속 파일 발급

아래 명령으로 이 저장소를 설치한다. 기존 복제본은 저장소 루트에서 `git pull --ff-only`, `git submodule update --init --recursive` 후 빌드한다. 마스터는 파일 검증에 두 서브모듈을 사용한다. 마스터 PC에는 AI 가중치가 필요 없다.

```powershell
git clone --recurse-submodules https://github.com/DeveloperAspiring/career-fit-master.git
Set-Location career-fit-master
java -version
javac -version
python --version
.\mvnw.cmd -B -ntp clean verify
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install .\slave\secondary
$masterIP = Read-Host "슬레이브에서 접근할 수 있는 이 PC의 고정 IPv4"
.\.venv\Scripts\python.exe -B scripts/network.py init --host $masterIP --port 9443
```

- `keytool`이 JDK PATH에 있어야 한다. 예를 들어 PC A가 `192.168.0.10`이면 이 주소를 입력한다. `127.0.0.1`은 한 PC 시험 전용이다. 사설망 또는 VPN에서 B와 C의 IP만 A의 TCP 9443에 접근하도록 방화벽을 설정한다. 외부에 MySQL을 개방할 필요가 없다.
- `.credentials\network\primary.json`은 B에, `.credentials\network\secondary.json`은 C에 따로 전달한다. 각 PC 저장소 루트에서 `New-Item -ItemType Directory -Force .credentials`로 폴더를 만든 뒤 받은 파일을 그곳에 둔다. 해당 계정만 읽을 수 있도록 보호한다. 파일에는 인증키가 있으므로 Git이나 메신저로 전달하지 않는다. `server.p12`와 `server.json`은 PC A 밖으로 복사하지 않는다.
- `init`은 기존 폴더를 덮어쓰지 않는다. 설치 완료 후 아래의 시험용 또는 지속 운영용 명령 중 하나만 사용한다.

### B. 첫 연결 확인용 마스터 실행

먼저 PC A에서 다음 명령을 실행한다. 기본 위치 `%ProgramFiles%\MySQL\MySQL Server 8.0\bin`에 MySQL이 있어야 한다. 설치된 운영 데이터와 분리한 임시 DB에서 합성 공시 한 건을 준비한다. `demo`도 Ctrl+C 전까지 연결을 받는다. 종료하면 시험 DB는 제거되며 다음 실행은 새 시험이다.

```powershell
.\.venv\Scripts\python.exe -B -u scripts/network.py demo
```

`LISTENING`이 나오면 B와 C에서 각자 다음 명령을 실행한다. 연결 순서는 자유롭다. 이미 실행한 슬레이브도 자동 재접속한다.

**PC B · 1차 저장소 루트**

```powershell
python -B -u network_worker.py --config .\.credentials\primary.json
```

**PC C · 2차 저장소 루트**

[2차 README](https://github.com/DeveloperAspiring/career-fit-second-stage-preprocessing#readme)의 모델 다운로드까지 마친 뒤 실행한다. `Get-ChildItem`은 예제 결과를 읽는 명령이다. 아래 명령이 네트워크 대기를 시작한다.

```powershell
.\.venv\Scripts\python.exe -B -u network_worker.py --config .\.credentials\secondary.json --models .\models
```

두 창의 `ONLINE`과 `WAITING`을 확인한다. 작업이 이미 있으면 바로 `ASSIGN`이 표시된다. A에서 `PRIMARY CP4 ADOPTED` → `SECONDARY READY` → `SECONDARY CP4 ADOPTED`를 확인한다. 작업자는 제출 후 다시 대기한다. 시험용 1차 문단은 모델 판정이 필요 없는 입력이다. C에서 실제 모델을 실행한다. 해당 작업이 끝나면 세 창에서 Ctrl+C로 시험을 종료할 수 있다.

### C. 지속 운영용 마스터 실행

1. PC A에 [기존 스키마](database/schema.sql)가 준비된 전용 MySQL 8.0 DB와 서비스 계정이 필요하다. 접속은 A의 `127.0.0.1`로 제한된다. 마스터가 시작하면서 DDL이나 시험 데이터를 적용하지 않는다. DB와 `runs\network`의 바인딩·검증 보관소는 함께 보존한다. 동일 DB에 마스터 한 대만 실행한다.
2. 시험용 계정과 별도로 운영 전용 인증 파일을 발급한다. 다른 폴더를 쓸 때는 `scripts/network.py --config .credentials\production init --host <IP>`처럼 하위 명령 앞에 `--config`를 지정한다. `serve`에도 같은 옵션을 쓰고 B와 C에 새 파일을 배포한다.
3. A의 저장소 루트에서 아래 명령을 실행한다. 예시는 기본 인증 폴더를 사용한다. 비밀번호는 콘솔 기록에 남기지 않는다.

```powershell
$env:DART_DB_NAME = Read-Host "MySQL DB 이름"
$env:DART_DB_PORT = "3306"
$env:DART_DB_USER = Read-Host "MySQL 계정"
$env:DART_DB_PASSWORD = [System.Net.NetworkCredential]::new("", (Read-Host "MySQL 암호" -AsSecureString)).Password
try {
    .\.venv\Scripts\python.exe -B -u scripts/network.py serve
} finally {
    Remove-Item Env:DART_DB_PASSWORD -ErrorAction SilentlyContinue
}
```

4. B와 C의 실행 명령은 위와 같다. 실제 공시에서 Qwen 검토가 필요하면 B의 [로컬 Qwen 설정](https://github.com/DeveloperAspiring/career-fit-first-stage-preprocessing#readme)을 먼저 완료한다. C에서 `--models`는 다운로드한 모델 루트를 가리킨다.
5. `serve`는 기존 DB의 대기 작업과 승인된 신규 바인딩을 처리한다. OpenDART 수집기를 시작하거나 데이터 사용 권한을 부여하지 않는다. 자동 수집 연동은 D절, 기존 바인딩 등록은 ‘승인된 작업 등록’ 절을 참조한다.

### D. 수집기 DB 자동 감지로 상시 실행하기

전체 상장사 정기공시(A)를 처리하려면 수집기 창에서 `DART_UNIVERSE=LISTED`를 선택하고 `DART_CORP_CODE`를 제거한다. 마스터의 DB 감지는 법인 수와 관계없이 동일하게 동작한다. 영숫자 종목코드와 일부 사업보고서의 특수 표기를 일관되게 검증하려면 마스터에서 `git submodule update --init --recursive`를 실행하고 1차 PC에서도 최신 버전으로 갱신한다. 이전 작업이 끝난 후 각 프로세스를 다시 시작한다.

PC A에서 **C절의 실행 명령 대신** 아래 명령을 사용한다. 설치와 인증은 A절, 전용 DB와 인증 폴더는 C절과 동일하다. [수집기](https://github.com/DeveloperAspiring/career-fit-batch-api#readme)를 같은 PC의 이웃 폴더에 설치하고 수집기 창과 마스터 창을 분리한다. 수집기만 OpenDART 키를 보유한다. 슬레이브에 DB 접속 정보와 원문 폴더를 공유할 필요가 없다.

1. PC A의 마스터 저장소 루트에서 실행한다. `DART_PRIMARY_MODEL`과 `DART_PRIMARY_WEIGHTS`는 B에서 실제로 쓰는 Qwen4 모델 ID와 GGUF 파일의 SHA-256이다. 아래 값은 시험에 사용한 모델 조합이다. 다른 파일이면 B에서 `(Get-FileHash -Algorithm SHA256 -LiteralPath "가중치 파일 경로").Hash.ToLowerInvariant()`로 확인한 값과 실제 모델 ID를 두 PC에 동일하게 지정한다.

```powershell
$env:DART_WATCH_STORAGE = [IO.Path]::GetFullPath((Join-Path $PWD "..\dart-storage"))
New-Item -ItemType Directory -Path $env:DART_WATCH_STORAGE -Force | Out-Null
$env:DART_PRIMARY_MODEL = "qwen4-35b-a3b-ud-iq3_xxs"
$env:DART_PRIMARY_WEIGHTS = "65a93afc97bbe7e478f096e3528b52aa1e3719d4641347bfb87dc5354cb2b775"
$env:DART_DB_NAME = Read-Host "전용 MySQL DB 이름"
$env:DART_DB_PORT = "3306"
$env:DART_DB_USER = Read-Host "마스터 MySQL 계정"
try {
    $env:DART_DB_PASSWORD = [Net.NetworkCredential]::new("", (Read-Host "MySQL 암호" -AsSecureString)).Password
    .\.venv\Scripts\python.exe -B -u scripts/network.py serve
} finally {
    Remove-Item Env:DART_DB_PASSWORD -ErrorAction SilentlyContinue
}
```

2. 기동 시 `WATCH PRIMARY_BUNDLE`, `SECONDARY_PROFILE`, `LISTENING`을 확인한다. 마스터는 기본 1차 규칙 `{"rules":{}}`의 바이트 지문을 사용한다. 별도의 승인된 규칙이 있으면 실행 전에 `$env:DART_PRIMARY_RULES`에 그 JSON 파일의 절대 경로를 지정한다. 다음 SQL로 배포 상태를 확인한다.

```sql
SELECT stage, status, LOWER(HEX(bundle_hash)) AS fingerprint
FROM dart_rule_release WHERE status='ACTIVE';
```

각 단계의 활성 지문이 기동 로그와 일치해야 한다. **이미 활성 규칙이 있다면 재등록하지 않는다.** 전용 신규 시험 DB에서 두 규칙이 모두 승인되고 활성 규칙이 없을 때만, DB 관리자가 기동 로그의 64자리 값을 각각 대입해 다음 예시를 사용할 수 있다. 자동 실행하는 SQL은 없다.

```sql
INSERT INTO dart_rule_release(stage,bundle_hash,bundle_ref,status,created_at,released_at) VALUES
 ('PRIMARY',UNHEX('<WATCH PRIMARY_BUNDLE 값>'),'rules.json','ACTIVE',UTC_TIMESTAMP(6),UTC_TIMESTAMP(6)),
 ('SECONDARY',UNHEX('<SECONDARY_PROFILE 값>'),'profile.json','ACTIVE',UTC_TIMESTAMP(6),UTC_TIMESTAMP(6));
```

3. PC B에서 [1차 실행 환경](https://github.com/DeveloperAspiring/career-fit-first-stage-preprocessing#readme)과 Qwen4의 로컬 OpenAI 호환 서버를 준비한다. 모델 ID와 가중치 지문은 1번에서 설정한 값과 일치시킨다. 인증이 필요한 경우 아래 명령 전에 `$env:STRATA_API_KEY`를 해당 PC에서만 주입한다.

```powershell
$env:PRIMARY_ENABLE_MODEL = "1"
$env:PRIMARY_DISABLE_CACHE = "1"
$env:STRATA_MODEL = "qwen4-35b-a3b-ud-iq3_xxs"
$env:PRIMARY_WEIGHTS_HASH = "65a93afc97bbe7e478f096e3528b52aa1e3719d4641347bfb87dc5354cb2b775"
$env:STRATA_PORT = "18432"
python -B -u network_worker.py --config .\.credentials\primary.json
```

4. PC C에서 B절의 2차 명령으로 대기한다. [2차 설치 안내](https://github.com/DeveloperAspiring/career-fit-second-stage-preprocessing#readme)에 따라 전용 가상환경에서 `.\.venv\Scripts\python.exe -B -m secondary_ai doctor`와 `.\.venv\Scripts\python.exe -B -m secondary_ai.download --models .\models --verify-only`를 통과한 전용 폴더를 사용한다. 모델 외에 캐시나 추가 가중치가 섞인 공용 폴더는 검증을 통과하지 못할 수 있다.
5. PC A의 별도 창에서 [수집기 README의 상시 수집 명령](https://github.com/DeveloperAspiring/career-fit-batch-api#readme)을 실행한다. 수집기의 `DART_STORAGE`는 마스터의 `DART_WATCH_STORAGE`와 같은 절대 경로다. 공시의 양 단계 정제 권한과 유효 기간을 갖춘 경우에만 수집기에 근거를 설정한다. 기존 단건 실행의 파일은 자동 감지 대상에서 제외한다.

마스터는 5초마다 DB를 조회한다. `COMPLETE` 회차에서 `ACQUIRED`로 등록한 현행 원문과 유효한 권한 및 활성 규칙을 확인하고 수집 스냅샷과 ZIP을 검증한다. 검증된 원문에서 1차 입력을 만든 뒤 CP0을 등록한다. 작업 ID는 DB에서 발급한다. 이미 1차 작업이 존재하는 버전은 재시작해도 다시 만들지 않는다. 실패·보류 작업은 기존 복구 정책에 따른다. `WATCH PRIMARY READY` → `PRIMARY CP4 ADOPTED` → `SECONDARY READY` → `SECONDARY CP4 ADOPTED`를 확인한다. 이 경로에서는 수동 `enqueue`가 필요 없다.

```sql
SELECT r.receipt_no, r.state, v.rights_state, t.stage, t.status, t.failure_count,
       t.input_result_id, x.id AS result_id, x.verification_state, x.validity
FROM dart_report r
JOIN dart_document_version v ON v.id=r.current_version_id
LEFT JOIN dart_refinement_task t ON t.version_id=v.id AND t.is_current=1
LEFT JOIN dart_refinement_result x ON x.task_id=t.id
ORDER BY r.id DESC, t.id LIMIT 30;
```

- `WATCH PRIMARY_RELEASE_REQUIRED` 또는 `SECONDARY_RELEASE_REQUIRED`가 나오면 로그의 지문과 승인된 배포를 확인한다. `WATCH BLOCKED`는 해당 버전의 원문 경로·지문·메타데이터·권한을 확인한다. 다른 입력은 계속 처리하고 해당 버전은 60초 후 다시 확인한다.
- 권한이 `UNKNOWN`이거나 회수·만료된 원문은 자동 배정하지 않는다. 서비스 게시와 의미 검토는 별도 절차다. DB·수집 저장소·마스터의 `runs\network`를 함께 보존한다. `DART_WATCH_STORAGE`를 설정하지 않으면 C절의 수동 등록 모드로 동작한다.

### 승인된 작업 등록

- 1차 입력은 `runs\network\bindings\<UUID>\` 아래에 준비한다. 필수 파일은 `manifest.json`, `source.zip`, `rules.json`이다. 선행 참조가 있으면 `prior.json`과 `first.json` 중 명세가 가리키는 파일도 넣는다. [입력 생성 예시](slave/primary/test_worker.py)의 `binding` 및 [입력 검증](slave/primary/worker.py)의 `fingerprint`를 참조한다. 등록한 폴더를 수정하지 않는다.
- DB의 `dart_report`, `dart_document_version`에 현행 원문과 유효한 사용권이 있어야 한다. `manifest.json`의 법인·내용 지문·버전·권한 버전·배포 ID·규칙 지문이 DB와 일치해야 한다. 신규 작업에는 `dart_rule_release`의 ACTIVE 배포본이 필요하다. 2차 자동 생성에는 양 단계 권한, 유효한 1차 채택본, 시작 시 출력되는 `SECONDARY_PROFILE`과 일치하는 SECONDARY 배포본이 필요하다. 권한·배포 등록은 운영 승인 절차에서 수행한다.
- 준비가 끝나면 PC A에서 아래 명령으로 UUID를 전달한다. DB의 READY 작업은 다시 등록할 필요가 없다.

```powershell
$id = Read-Host "승인된 바인딩 폴더 UUID"
.\.venv\Scripts\python.exe -B scripts/network.py enqueue $id
```

등록 표시는 `queue`에서 DB 준비가 끝난 후 `queued`로 이동한다. `QUEUE_BLOCKED`는 입력·권한·배포 정보를 확인한다. `SECONDARY_RELEASE_REQUIRED`는 2차 프로필의 승인 여부를 확인한다. 마스터가 1차 CP4와 권한을 다시 확인한 뒤 2차를 배정한다. 결과는 `dart_refinement_result`와 `runs\network\vault` 및 `runs\network\secondary\vault`에서 확인한다. 의미 검토와 사용자 공개는 별도 절차다.

### 재접속 및 유지 관리

- 대기 중 3초 간격으로 작업을 요청한다. 작업 중 5초마다 연결과 작업 권한을 확인한다. DB 생존 신호는 약 10초 주기로 갱신한다. 서버는 무응답 연결을 60초 후 종료한다. 작업자는 재연결 간격을 1초에서 최대 30초까지 늘린다.
- 연결이 끊긴 ASSIGNED·EXECUTING 임대는 `LINK_LOST`로 회수한다. 새 작업은 최대 3회 실패 후 HELD로 보류한다. 검증된 CP2가 있으면 재사용한다. CP3 접수 이후에는 마스터가 검증을 계속한다. 파일 한도는 개별 256MiB, 합계 512MiB, 2차 결과 한 건은 64MiB다.
- `RECONNECT`가 반복되면 IP·포트, 각 PC의 시각, 중복 실행, 역할별 인증 파일 및 `dart_worker_node`를 확인한다. 생존 신호가 90초 지나면 SUSPECT, 추가 24시간 후 ISOLATED가 된다. 권한을 검토한 후 해당 노드만 교체하려면 마스터와 해당 슬레이브를 중지하고 `.\.venv\Scripts\python.exe -B scripts/network.py rotate PRIMARY` 또는 `rotate SECONDARY`를 실행한다. 발급된 해당 JSON을 다시 전달하고 재기동한다. 인증서는 365일간 유효하다. 만료 전 또는 IP 변경 시 새 인증 폴더에 `init`을 실행하고 양쪽 파일을 교체한다.
- 프로그램은 창을 닫거나 PC를 종료할 때까지 동작한다. `serve`는 Java 프로세스가 비정상 종료하면 15초 후 재시작한다. 재부팅 자동 시작이 필요하면 각 PC의 작업 스케줄러에서 해당 계정으로 부팅 시 실행, 실패 시 재시작, 실행 시간 제한 해제, 중복 실행 방지를 설정한다. 시작 위치는 저장소 루트다. A의 서비스 계정에는 비밀 관리 도구로 DB 환경 변수를 주입한다. DB 비밀번호를 실행 인수에 쓰지 않는다.
- 작업 로그와 보관소의 디스크 사용량, 인증서 만료, HELD 건수를 모니터링한다. DB가 참조 중인 보관소 파일은 삭제하지 않는다. 두 저장소의 코드가 바뀌면 고정된 버전과 맞추고 `scripts/network.py profile`로 프로필을 다시 산출해 승인받은 뒤 마스터를 재시작한다.

### 한 PC에서 네트워크 통합 시험 재현

마스터의 빌드를 완료하고 2차 AI 가상환경과 모델을 준비한다. 아래 예시는 마스터와 2차 저장소가 형제 폴더일 때 사용한다. 별도 프로세스와 전용 임시 MySQL, 루프백 TLS 포트를 사용한다. `--fault`를 넣으면 1차 CP2 승인 직후 자식 프로세스를 종료해 재배정과 재개까지 검증한다.

```powershell
python -B scripts/check-link.py
$ai = "..\career-fit-second-stage-preprocessing\.venv\Scripts\python.exe"
& $ai -B scripts/check-network.py --models ..\career-fit-second-stage-preprocessing\models --fault
```

`SECONDARY CP4 ADOPTED`, `RESTART and idle heartbeat OK`, `temporary MySQL stopped` 및 종료 코드 0을 확인한다. 실제 PC 사이의 방화벽·라우팅은 위 세 PC 절차로 따로 확인한다.

## 기존 단일 PC 빌드와 기동 확인

Windows PowerShell, Git, JDK 21, Python 3.12가 필요하다. `java`, `javac`, `python`을 PATH에서 실행할 수 있어야 한다. 첫 빌드에는 Maven Central 연결이 필요하다. 두 슬레이브를 고정된 버전으로 가져오도록 서브모듈을 포함해 복제한다.

```powershell
git clone --recurse-submodules https://github.com/DeveloperAspiring/career-fit-master.git
Set-Location career-fit-master
.\mvnw.cmd -B -ntp clean verify
java -jar master/target/master-0.1.0-SNAPSHOT.jar
```

이미 일반 복제로 받았다면 저장소 루트에서 `git submodule update --init --recursive`를 실행한 뒤 다시 빌드한다. 정상 기동 시 `role=MASTER`와 `code=CHECK_COMPLETED`가 출력되고 종료된다. 기본 JAR은 드라이버와 배치 기동을 점검한다. 장기 실행 스케줄러나 HTTP 서버를 시작하지 않는다.

## 두 슬레이브와 연동 시험

위 빌드 후 같은 폴더에서 실행한다. 기존 MySQL이나 GPU 없이도 작업자와 메시지를 교환할 수 있다. 새 가상환경을 만들고 PyPI에서 의존성을 설치한다.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install --disable-pip-version-check .\slave\secondary
.\.venv\Scripts\python.exe -B -m unittest discover -s slave/secondary/tests
.\.venv\Scripts\python.exe -B scripts/check-projection.py
.\.venv\Scripts\python.exe -B slave/secondary/interop/test/acceptance.py
.\.venv\Scripts\python.exe -B slave/secondary/interop/test/producer.py
```

2차의 DDL 대조를 포함한 단위 시험, 1차 산출물 투영, Java와 Python 프로세스 사이의 배정·재개·제출 검증이 차례로 실행된다. 합성 예시와 모델 대역을 사용한다. 각 명령이 `OK`로 끝나는지 확인한다.

## 격리 MySQL 시험

Windows의 기본 위치 `%ProgramFiles%\MySQL\MySQL Server 8.0\bin`에 MySQL 8.0이 설치되어 있어야 한다. 먼저 위 Maven 빌드를 완료한다. 한 작업 폴더에서 Maven 시험은 순차로 실행한다.

```powershell
python -B scripts/isolated-mysql.py --synthetic
```

시험용 데이터 디렉터리와 임의의 루프백 포트에 전용 MySQL을 만들고 [DDL](database/schema.sql)을 적용한다. 1차 CP4 채택을 확인한 뒤 서버를 정리한다. 종료 코드 0과 새 `runs/trial-…/snapshot.json`을 함께 확인한다. 운영 DB에 접속하지 않는다.

## 2차 실모델과 CP4 연동

[2차 README](slave/secondary/README.md)의 1~2절에서 CUDA 환경을 설치하고 모델을 받는다. 이 마스터를 이미 복제했다면 `slave/secondary`에서 설치를 진행해도 된다. 2차 폴더에서 설정한 `$py`와 `$models`는 절대 경로다. 같은 PowerShell에서 마스터 루트로 돌아와 위 Maven 빌드와 MySQL 설치를 확인한 뒤 실행한다.

```powershell
& $py -B scripts/check-bundled-ai.py --models $models
```

[인수 시험](scripts/check-bundled-ai.py)은 합성 1차 입력과 실제 2차 모델을 사용한다. `SecondaryMaster.runBundled`가 서브모듈의 로컬 AI 런타임을 실행한다. 별도 연구용 폴더나 외부 AI 서비스가 필요 없다. `SECONDARY CP4 ADOPTED`와 `runs/trial-…/secondary-check.json`의 `runtime=bundled`, `live=true`, `adopted`를 확인한다. 이 경로에서도 작업 배정과 최종 채택은 임시 MySQL을 사용하는 마스터가 담당한다. 가중치 전체 검증과 GPU 로딩 시간이 필요하다.

## 실제 서비스와의 경계

- [OpenDART 수집기](https://github.com/DeveloperAspiring/career-fit-batch-api)는 원문과 취득 상태를 파일로 저장한다. 공시 사용 권한과 유효한 규칙 배포본을 확인한 뒤 정제 입력을 준비한다.
- [1차](slave/primary)와 [2차](slave/secondary)는 표준 입출력으로 연결된다. [마스터 계약](specs/002-database-schema/contracts/master.md)에 따라 슬레이브가 DB에 직접 쓰지 않는다.
- 기존 [1·2차 동시 장애 복구 시험](scripts/check-live-recovery.py)는 전용 Strata, 로컬 Qwen과 Gemma 가중치, Memorilla 실험실 어댑터, 승인한 프로필 및 수집본이 필요하다. 이들은 저장소에 포함되지 않는다. 격리 시험의 사용권은 실제 제공용 권한으로 사용할 수 없다.

## 2차 오류 확인과 복구

새 2차 작업자를 배포하기 전에 마스터부터 갱신한다. 진행 중인 작업을 마치고 마스터의 `git submodule update --init --recursive`로 검증기 버전을 맞춘다. 기존 인증 폴더를 유지하고 기존 프로필을 백업한 후 `.\.venv\Scripts\python.exe -B scripts/network.py profile`로 프로필을 다시 만든다. 새 프로필을 D절의 절차로 승인한 뒤 마스터를 재시작하고 같은 버전의 2차 작업자를 연결한다. 변경된 프로필로 과거 작업의 입력 지문을 덮어쓰지 않는다.

마스터는 이전 작업자의 단일 코드도 수신한다. 새 작업자의 ERROR는 범주·실패 단계·원인을 검증하고, 수신과 작업 상태 변경을 한 트랜잭션에 저장한다. 예를 들어 `MODEL_UNAVAILABLE:EXTRACT_6:BAD_CITATION`은 6번째 그룹의 인용 검증 실패다. 마지막 진행 보고와 실제 실패 단계가 달라도 실행의 `substep`에는 오류 보고 단계가 남는다. 원인 통계를 낼 때는 `SUBSTRING_INDEX(reason_code, ':', 1)`로 기존·신규 형식의 범주를 조회한다.

```sql
SELECT a.task_id, a.id AS attempt_id, a.lease_epoch, a.state, a.substep,
       r.decision, r.reason_code, t.status, t.failure_count, t.next_retry_at
FROM dart_refinement_attempt AS a
JOIN dart_refinement_task AS t ON t.id = a.task_id
JOIN dart_worker_receipt AS r ON r.attempt_id = a.id AND r.message_type = 'ERROR'
WHERE a.stage = 'SECONDARY'
ORDER BY r.id DESC LIMIT 30;
```

- 모델의 잘못된 인용, 모호한 출처, 후보 수 초과는 제한된 재생성 후에도 실패하면 `FAILED`로 기록하고 지연 후 새 임대에 재배정한다. 네트워크 기본 한도는 최초 실행 포함 3회다. 한도 소진 시 `HELD`로 전환한다.
- 유효한 CP2가 있으면 기존 재개 검사를 통과한 경우에만 재사용한다. 손상된 재개 파일은 무효화하고 원래 입력부터 재시도한다. 원문·위치·지문이 잘못된 경우에는 자동 처리를 보류한다. 권한과 현행 1차 결과, 효력 버전을 재확인한다.
- 기존 `INPUT_INVALID` 이력은 세부 원인을 복원할 수 없다. 보류 건은 원문과 실행 기록을 확인하고 승인된 절차로 재처리한다. 기존 결과·임대 번호나 보류 상태를 SQL로 직접 변경하지 않는다.
