# Career Fit · DART 공통 마스터

MySQL에서 원문·선행 결과의 효력을 확인해 1차와 2차 작업을 각각 배정한다. 마스터가 임대 회수, CP2 재개, CP3 후보 검증, CP4 채택과 종속 결과 차단을 관리한다.

## 빌드와 기동 확인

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
