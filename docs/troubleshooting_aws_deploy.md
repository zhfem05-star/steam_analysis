# AWS 서버 배포 중 해결한 문제 정리 (2026-12-05~06)

Lightsail 서버에 수집 파이프라인을 올리면서 부딪힌 문제와 해결 과정을 학습용으로 정리한다.
각 항목은 **증상 → 원인 → 확인 방법 → 해결 → 배운 개념** 순서로 적었다.
IP·키 같은 값은 `<서버 공인 IP>`, `<Tailscale IP>` 등 자리표시자로 바꿨다.

| # | 문제 | 분야 | 영향 |
|---|---|---|---|
| 1 | VS Code 선택 영역으로 액세스 키 노출 | 보안 | 키 교체 필요 |
| 2 | `ssh-keygen`이 키를 저장하지 못함 | Windows·SSH | 키 미생성 |
| 3 | 자동화 도구가 암호 걸린 SSH 키를 못 씀 | SSH | 접속 불가 |
| 4 | Lightsail 기본 방화벽이 22·80번을 전체 공개 | 네트워크 보안 | 무차별 접속 노출 |
| 5 | `airflow-init` 권한 오류를 "완료"로 숨김 | Docker·셸 | DB 초기화 실패를 모름 |
| 6 | 서버에서 Steam API 응답이 로컬보다 6배 느림 | HTTP·TLS | 매시 수집이 1시간 초과 위험 |
| 7 | 아무 작업 없이 CPU가 한도에 고정 | 클라우드 CPU 크레딧 | 서버 전체 성능 저하 |
| 8 | 리뷰 연산자 인자가 Airflow 속성을 덮어씀 | Airflow·Python | init·DAG 등록 실패 |
| 9 | `airflow dags test`가 실패 후 재시도를 끝없이 반복 | Airflow | 실패 알림 시험 불가 |
| 10 | 강제 종료한 시험 run이 예약 실행을 막음 | Airflow | 매시 수집 12분 지연 |
| 11 | PC 재부팅 후 SSH 접속 거부 | Windows·SSH | 서버 접속 불가 |
| 12 | push 후 git 원격 추적 ref 깨짐 | Git | push 오류 메시지 |

---

## 1. VS Code 선택 영역으로 액세스 키 노출

**증상**
- 다운로드한 `accessKeys.csv`를 VS Code로 연 채 시크릿 키 줄을 선택해 둔 상태로 AI 도우미에게 메시지를 보냄
- 선택 영역이 메시지에 자동 첨부되어 시크릿 키가 대화 기록에 남음

**원인**
- IDE 연동 AI 도구는 현재 선택한 코드를 문맥으로 함께 보냄. 사용자가 의도하지 않아도 전송됨

**해결**
1. IAM 콘솔에서 새 액세스 키 발급 → `aws configure`로 교체
2. 새 키로 `aws sts get-caller-identity` 성공 확인
3. 기존 키 **비활성화 → 삭제**
4. 다운로드한 csv 삭제

**배운 개념**
- 노출된 비밀 값은 "아무도 안 썼을 것"이라고 가정하지 않고 **교체(rotation)** 하는 것이 원칙
- 비활성화 후 삭제 순서: 비활성화 상태에서 문제가 생기면 다시 켤 수 있어 안전
- 비밀 파일은 IDE 대신 메모장 등 연동 없는 편집기로 열기

**더 공부할 키워드**: secret rotation, IAM access key best practices, IAM Identity Center(장기 키 대신 임시 자격 증명)

---

## 2. `ssh-keygen`이 키를 저장하지 못함

**증상**
- 암호(passphrase)까지 입력했는데 키 파일이 어디에도 없음

**원인**
- `C:\Users\<사용자>\.ssh` 폴더가 없었음. Windows OpenSSH의 `ssh-keygen`은 폴더를 만들어 주지 않고, 마지막 저장 단계에서 `Saving key failed`로 실패함

**확인 방법**
```powershell
Test-Path "$env:USERPROFILE\.ssh"
```

**해결**
```powershell
New-Item -ItemType Directory -Force "$env:USERPROFILE\.ssh"
ssh-keygen -t ed25519 -f "$env:USERPROFILE\.ssh\steam-lightsail" -C steam-lightsail
```

**배운 개념**
- PowerShell의 `$env:USERPROFILE`은 Git Bash에서 해석되지 않음. 셸마다 경로 표기가 다르다(Git Bash는 `~/.ssh`)
- ed25519는 RSA보다 키가 짧고 빠르며 현재 권장되는 SSH 키 알고리즘

---

## 3. 자동화 도구가 암호 걸린 SSH 키를 못 씀

**증상**
- 서버까지 네트워크는 연결되는데 `Permission denied (publickey)`

**원인**
- 키에 암호가 걸려 있는데 자동화 도구는 `BatchMode=yes`(대화형 입력 불가)로 접속함. 암호를 물어볼 수 없으니 키를 못 씀

**해결: ssh-agent에 키를 한 번 등록**
```powershell
# 관리자 PowerShell (Windows는 ssh-agent 서비스가 기본 비활성)
Set-Service ssh-agent -StartupType Manual
Start-Service ssh-agent

# 일반 터미널: 암호 입력은 이때 한 번만
ssh-add "$env:USERPROFILE\.ssh\steam-lightsail"
```

**배운 개념**
- ssh-agent: 암호를 푼 개인 키를 메모리에 들고 있다가 SSH 클라이언트의 서명 요청을 대신 처리
- 개인 키 파일은 암호화된 채 디스크에 남아 있어 파일이 유출돼도 암호 없이는 못 씀
- Windows ssh-agent는 재부팅 후에도 등록한 키를 기억함. 작업이 끝나면 `ssh-add -d <키>`로 제거
- Git Bash의 `ssh`와 Windows의 `ssh.exe`는 서로 다른 agent를 씀. Windows agent를 쓰려면 `C:\Windows\System32\OpenSSH\ssh.exe`를 명시

---

## 4. Lightsail 기본 방화벽이 22·80번을 전체 공개

**증상**
- 서버를 새로 만들면 22번(SSH)과 80번(HTTP)이 `0.0.0.0/0`(모든 IP)에 열려 있음

**해결 과정**
1. 생성 직후: 80번 닫고 22번은 작업 PC 공인 IP `/32`만 허용
   ```powershell
   $my = (Invoke-RestMethod https://checkip.amazonaws.com).Trim()
   aws lightsail put-instance-public-ports --instance-name steam-server `
     --port-infos "fromPort=22,toPort=22,protocol=tcp,cidrs=$my/32"
   ```
2. 서버에 Tailscale 설치 → 사설망 IP로 SSH 되는 것 확인
3. 공개 포트 전부 닫기
   ```powershell
   aws lightsail put-instance-public-ports --instance-name steam-server --port-infos "[]"
   ```
4. 검증: 공인 IP로 22·8080·5432·5434·9094·8333 접속 시도 → 전부 차단, Tailscale IP로 SSH 성공

**배운 개념**
- `/32`는 IP 주소 1개를 뜻하는 CIDR 표기
- Tailscale(WireGuard 기반)은 서버가 **밖으로** 연결을 맺어 사설망을 구성하므로 들어오는 포트를 열 필요가 없음
- "들어오는 포트 0개"가 되면 인터넷에서 무차별 대입(brute force) 대상이 사라짐
- 사설망 접속이 끊겼을 때의 복구 경로(클라우드 API로 방화벽 임시 개방)를 미리 알고 닫아야 함
- 공유기 재시작 등으로 집 IP는 바뀔 수 있어 IP 제한 방식은 임시로만 사용

**더 공부할 키워드**: CIDR, WireGuard, zero trust network, bastion host vs VPN

---

## 5. `airflow-init` 권한 오류를 "완료"로 숨김

**증상**
```text
PermissionError: [Errno 13] Permission denied: '/opt/airflow/logs/scheduler'
ValueError: Unable to configure handler 'processor'
Airflow 초기화 완료!          ← 실패했는데 완료 출력
airflow-init exited with code 0
```

**원인 ① 파일 소유자 불일치**
- `./logs:/opt/airflow/logs` bind mount에서 호스트에 폴더가 없으면 Docker가 **root 소유**로 만듦
- 컨테이너 안의 Airflow는 UID 50000으로 실행되어 root 소유 폴더에 쓸 수 없음
- 로컬(Windows Docker Desktop)은 파일 시스템 공유 계층이 권한을 느슨하게 처리해서 드러나지 않았음

**원인 ② 셸 스크립트가 오류를 무시**
- init 명령이 여러 줄 bash 스크립트인데 `set -e`가 없어 `airflow db init`이 실패해도 다음 줄로 진행
- 스크립트의 종료 코드는 **마지막 명령(echo)** 의 결과라 0이 됨

**확인 방법**
```bash
ls -ld logs                                   # 소유자 확인 → root root
docker run --rm --entrypoint id steam-airflow:latest   # 컨테이너 UID → 50000
```

**해결**
```bash
sudo chown -R 50000:0 logs     # 서버에서 기동 전 1회
```
```yaml
# docker-compose-local.yml airflow-init 명령 맨 앞
set -e
airflow db init
...
```

**배운 개념**
- 리눅스 권한은 이름이 아니라 **숫자 UID/GID**로 판단. 컨테이너 안팎의 UID가 같아야 함
- bash `set -e`: 명령이 실패하면 즉시 중단. `set -o pipefail`까지 쓰면 파이프 중간 실패도 잡음
- "성공 메시지가 나왔다"와 "성공했다"는 다르다. 종료 코드와 로그 내용을 같이 봐야 함

**더 공부할 키워드**: Docker bind mount permissions, user namespace, `set -euo pipefail`

---

## 6. 서버에서 Steam API 응답이 로컬보다 6배 느림

**증상**
- 서버에서 동접자 API 300건(초당 5건 목표) → 60초 예상이 **288초**, p95 지연 2.08초
- 429·403 차단은 0건. 막힌 게 아니라 느린 것

**원인 찾기: 구간별 시간 측정**
```bash
curl -s -o /dev/null -w "%{time_namelookup} %{time_connect} %{time_appconnect} %{time_starttransfer} %{time_total}\n" "$URL"
```
| 구간 | 의미 | 측정 |
|---|---|---|
| `time_namelookup` | DNS 조회 | 0.001~0.07초 |
| `time_connect` | TCP 연결 | 0.005~0.07초 |
| `time_appconnect` | **TLS 핸드셰이크 완료** | 0.15~0.48초 |
| `time_total` | 전체 | 0.31~0.59초 |

- 같은 연결로 10건 연속 요청(keep-alive): 첫 건 0.48초, 이후 **0.08초**
- Python 컨테이너 비교(40건)

| 방식 | p50 | p95 |
|---|---|---|
| `requests.get` (매번 새 연결) | 1.15초 | 2.15초 |
| `requests.Session().get` (연결 재사용) | 0.08초 | 0.38초 |

- 원인: Hook이 `requests.get`을 써서 **호출마다 TCP 연결 + TLS 핸드셰이크**를 새로 함. 서버 CPU 제한(7번)까지 겹쳐 핸드셰이크의 암호 연산이 더 느려짐
- 로컬 부하 테스트 스크립트는 `Session`을 썼기 때문에 이 차이가 숨어 있었음

**해결** (`plugins/hooks/steam_api.py`)
```python
def __init__(self, api_key: str | None = None) -> None:
    self._api_key = api_key
    self._session = requests.Session()   # 연결 풀 재사용

def _request(...):
    resp = self._session.get(url, params=params, timeout=_TIMEOUT)
```
- 결과: 300건 288초 → **81초**, p95 2.08초 → **0.41초**
- 여러 스레드가 Hook 하나를 같이 쓰던 `steam_app_details_to_s3.py`는 `threading.local()`로 스레드마다 Hook을 따로 만들도록 변경 (`requests.Session`은 스레드 안전이 보장되지 않음)

**배운 개념**
- HTTPS 요청 1건 = DNS → TCP 3-way handshake → TLS handshake → 요청/응답. 앞의 세 단계는 연결을 재사용하면 생략됨
- HTTP keep-alive와 connection pool(`requests.Session` 내부의 urllib3 pool)
- 측정 도구의 조건(Session 사용 여부)이 실제 코드와 다르면 측정 결과가 실제 성능을 대표하지 못함

**더 공부할 키워드**: TLS 1.2 vs 1.3 handshake, HTTP keep-alive, urllib3 connection pool, curl `-w` timing variables

---

## 7. 아무 작업 없이 CPU가 한도에 고정 (CPU 크레딧 소진)

**증상**
- 매시 수집 시험 실행이 10분 넘게 끝나지 않음
- `uptime` load average 5.8 (2코어 서버)
- `top`의 CPU 줄에 `71.4 st`

**원인 찾기 ① steal time**
- `st`(steal): 가상 머신이 CPU를 쓰려 했지만 **하이퍼바이저가 다른 곳에 배정해서 못 쓴 시간**
- 버스트형 인스턴스에서 크레딧이 떨어지면 steal이 크게 올라감

**원인 찾기 ② Lightsail 지표**
```powershell
aws lightsail get-instance-metric-data --instance-name steam-server `
  --metric-name BurstCapacityPercentage --period 1800 `
  --start-time <시작> --end-time <끝> --unit Percent --statistics Average
```
- `BurstCapacityPercentage` ≈ 0%, `CPUUtilization`이 스택 기동 직후부터 4시간 넘게 **정확히 20.0%** 고정
- Lightsail 4GB 번들은 **지속 사용 한도(baseline) 20%** = 2코어 중 0.4코어. 이를 넘는 수요는 크레딧으로만 감당
- 사용률이 20%에 붙어 있다 = 수요가 한도 이상이라 잘리고 있다

**원인 찾기 ③ 컨테이너별 실제 CPU 사용량 (cgroup v2)**
```bash
# 컨테이너별 누적 CPU 시간(마이크로초)을 60초 간격으로 두 번 읽어 차이 계산
cat /sys/fs/cgroup/system.slice/docker-<컨테이너ID>.scope/cpu.stat   # usage_usec
```
| 컨테이너 | 유휴 상태 사용량 | 원인 |
|---|---|---|
| airflow-scheduler | 0.98코어 | DAG 15개를 30초마다 재파싱 + healthcheck가 30초마다 `airflow jobs check` CLI 실행 |
| kafka | 0.68코어 | healthcheck가 10초마다 `kafka-broker-api-versions.sh` 실행 = **JVM을 매번 새로 기동** |
| airflow-postgres | 0.16코어 | scheduler의 잦은 조회 |
| 합계 | **1.91코어** | 한도 0.4코어의 약 5배 |

- 로컬 PC는 코어가 많고 크레딧 제한이 없어 드러나지 않았음
- `docker stats`의 CPU%는 steal이 심할 때 왜곡될 수 있어 cgroup 누적값으로 측정

**해결** (`docker-compose-server.yml`, 서버에만 적용)
```yaml
kafka:
  healthcheck:
    # JVM 대신 bash 내장 /dev/tcp로 포트만 확인
    test: ["CMD-SHELL", "bash -c 'exec 3<>/dev/tcp/127.0.0.1/9092'"]
    interval: 60s

airflow-scheduler:
  environment:
    AIRFLOW__SCHEDULER__MIN_FILE_PROCESS_INTERVAL: '600'   # 재파싱 30초 → 10분
    AIRFLOW__SCHEDULER__DAG_DIR_LIST_INTERVAL: '600'
    AIRFLOW__SCHEDULER__PARSING_PROCESSES: '1'
    AIRFLOW__SCHEDULER__ENABLE_HEALTH_CHECK: 'true'        # 내장 HTTP 헬스 서버(8974)
  healthcheck:
    test: ["CMD", "curl", "--fail", "--silent", "http://localhost:8974/health"]
    interval: 60s
```
- 결과: 유휴 CPU **1.91코어 → 0.08코어**, steal 0%
- 대가: DAG 파일 수정이 scheduler에 반영되기까지 최대 10분

**배운 개념**
- 버스트형 인스턴스(Lightsail, EC2 T 계열): 평소 baseline 이하로 쓰면 크레딧이 쌓이고, 넘으면 크레딧을 소모. 크레딧이 0이면 baseline으로 제한
- healthcheck는 "주기 × 1회 비용"이 상시 부하가 됨. **프로세스를 새로 띄우는 검사**(JVM, Python CLI)는 비쌈
- Airflow scheduler는 DAG 파일을 주기적으로 import해서 다시 파싱함. 무거운 라이브러리(polars 등)를 최상단에서 import하면 파싱 비용이 커짐
- 지표 하나(사용률 20%)만 보면 "여유 있어 보임". 한도와 함께 봐야 의미가 생김

**더 공부할 키워드**: burstable instance CPU credits, CPU steal time, cgroup v2 `cpu.stat`, Airflow DAG parsing best practices(top-level code 최소화), Docker healthcheck 비용

---

## 8. 리뷰 연산자 인자가 Airflow 속성을 덮어씀

**증상**
```text
File ".../airflow/models/dag.py", line 1067, in _time_restriction
    earliest = timezone.coerce_datetime(min(start_dates))
TypeError: '<' not supported between instances of 'DateTime' and 'int'
```
- `airflow db init` 실패 (5번의 `set -e`를 넣은 뒤 드러남)
- `steam_bronze_02_review_extract` DAG의 일시정지 값이 `None`으로 표시됨(정상 등록 실패)

**원인**
```python
class SteamReviewsToKafkaOperator(BaseOperator):
    def __init__(self, ..., start_date: int | None = None, end_date: int | None = None, **kwargs):
        super().__init__(**kwargs)
        self.start_date = start_date   # ← Steam 날짜 필터용 Unix 초(946684800)
        self.end_date = end_date
```
- `BaseOperator`에는 이미 `start_date`·`end_date` 속성이 있음. **task의 실행 기간**(datetime)을 뜻함
- 하위 클래스가 같은 이름에 정수를 넣어 Airflow가 task 시작일을 정수로 읽음 → DAG 시작일 계산 중 datetime과 int 비교에서 오류

**해결**
- 연산자 인자를 `review_start_date`·`review_end_date`로 이름 변경 (DAG, 테스트 함께 수정)
- 회귀 테스트 추가: 연산자를 만든 뒤 `op.start_date`, `op.end_date`가 정수가 아닌지 확인

**배운 개념**
- 프레임워크 기반 클래스를 상속할 때 **부모의 속성 이름과 겹치지 않게** 이름을 지어야 함 (Python은 경고 없이 덮어씀)
- Airflow `BaseOperator`의 예약된 이름 예: `start_date`, `end_date`, `owner`, `retries`, `pool`, `queue`, `priority_weight`
- 한 번에 드러나지 않던 버그가 오류 숨김(5번)을 고치자 드러남. 실패를 숨기는 코드는 다른 버그까지 숨김

**더 공부할 키워드**: attribute shadowing, Airflow BaseOperator parameters, Liskov substitution principle

---

## 9. `airflow dags test`가 실패 후 재시도를 끝없이 반복

**증상**
- Slack 실패 알림을 시험하려고 일부러 실패하는 실행을 `airflow dags test`로 돌림
- DAG 설정은 `retries: 2`인데 40분 넘게 `Marking task as UP_FOR_RETRY`만 2분 간격으로 반복, 최종 실패(FAILED)에 도달하지 않아 알림도 안 감

**원인**
- `airflow dags test`(Airflow 2.8)는 scheduler 없이 한 프로세스에서 task를 직접 돌리는 디버그 도구. 이 경로에서는 시도 횟수(`try_number`)가 늘지 않아 "재시도 2번 후 실패" 조건에 도달하지 못함

**해결**
- 시험할 때만 task의 재시도를 0으로 바꿔 `dag.test()` 호출
```python
from airflow.models import DagBag
dag = DagBag("/opt/airflow/dags/steam_players_hourly_DAG.py", include_examples=False).get_dag("steam_players_01_hourly")
for task in dag.tasks:
    task.retries = 0          # 시험용: 즉시 최종 실패
dag.test(execution_date=<3시간 전 정시>)   # 슬롯 검사에 걸려 즉시 실패 → on_failure_callback 실행
```
- 결과: `Slack 응답: 200 / ok` 2건

**배운 개념**
- 디버그용 실행 경로(`dags test`)와 실제 scheduler 경로는 동작이 다를 수 있음. 재시도·콜백·동시 실행 제한처럼 scheduler가 담당하는 기능은 실제 경로로 확인하거나 조건을 단순화해서 시험
- 실패 알림 시험은 데이터를 쓰기 전 단계에서 실패하게 만들어야 부작용이 없음 (여기서는 슬롯 시각 검사)

---

## 10. 강제 종료한 시험 run이 예약 실행을 막음

**증상**
- DAG를 켰는데 매시 수집의 11:00 정시 실행이 생기지 않음

**원인**
- 9번에서 무한 재시도하던 `dags test` 프로세스를 강제 종료(kill)함. 프로세스가 죽으면서 메타 DB의 run 기록은 `running`으로 남음
- 매시 DAG는 `max_active_runs=1`이라 "실행 중인 run"이 하나 있으면 새 예약 run을 만들지 않음

**확인 방법**
```bash
airflow dags list-runs -d steam_players_01_hourly -o plain   # manual__... running 이 남아 있음
```

**해결**: 남은 run과 그 task를 failed로 정리
```python
from airflow.models import DagRun, TaskInstance
from airflow.utils.session import create_session
from airflow.utils.state import DagRunState, TaskInstanceState

with create_session() as session:
    for run in session.query(DagRun).filter(
        DagRun.dag_id == "steam_players_01_hourly",
        DagRun.state == DagRunState.RUNNING,
        DagRun.run_id.like("manual__%"),
    ):
        for ti in session.query(TaskInstance).filter(
            TaskInstance.dag_id == run.dag_id, TaskInstance.run_id == run.run_id
        ):
            if ti.state not in (TaskInstanceState.SUCCESS, TaskInstanceState.FAILED):
                ti.state = TaskInstanceState.FAILED
        run.state = DagRunState.FAILED
    session.commit()
```
- 정리 직후 scheduler가 11:00 run을 만들어 11:12에 시작. 슬롯과 실행 차이 허용 범위(45분) 안이라 정상 적재

**배운 개념**
- Airflow 상태는 메타 DB에 있음. 프로세스를 강제로 죽이면 상태를 정리할 기회가 없어 "유령 run"이 남음
- `max_active_runs`, `catchup=False` 같은 scheduler 설정이 어떤 run을 막거나 만드는지 이해해야 함
- `catchup=False`인 DAG를 켜면 **가장 최근에 끝난 구간 1회는 바로 실행**됨 (게임 목록·가격이 켜자마자 돈 이유)

**더 공부할 키워드**: Airflow DagRun state, max_active_runs, catchup, zombie task

---

## 11. PC 재부팅 후 SSH 접속 거부

**증상**
- 전날 잘 되던 SSH가 `Permission denied (publickey)`

**원인**
- ssh-agent 서비스 시작 유형을 "수동(Manual)"으로 설정해서 PC 재부팅 후 서비스가 꺼져 있었음
- `ssh-add -l` → `Error connecting to agent`

**해결**
```powershell
Start-Service ssh-agent      # 키는 Windows agent가 기억하고 있어 다시 등록할 필요 없음
ssh-add -l                   # steam-lightsail 키 확인
```
- 매번 켜기 싫으면 관리자 PowerShell에서 `Set-Service ssh-agent -StartupType Automatic`

**배운 개념**
- Windows 서비스의 시작 유형: Disabled(사용 안 함) / Manual(요청 시) / Automatic(부팅 시)
- 편의와 보안의 균형: Automatic이면 PC에 로그인한 누구나 키를 쓸 수 있음. 작업할 때만 켜는 방식도 선택지

---

## 12. push 후 git 원격 추적 ref 깨짐

**증상**
```text
error: update_ref failed for ref 'refs/remotes/origin/feat/aws-deploy':
cannot lock ref ...: unable to resolve reference ...: reference broken
```

**원인**
- `.git/refs/remotes/origin/feat/aws-deploy` 파일 내용이 전부 0바이트(`\0`)로 채워져 있었음. 작업 중 E: 드라이브가 잠시 사라졌다 돌아온 일이 있어 그때 쓰기가 중간에 끊긴 것으로 추정

**확인 방법**
```bash
git ls-remote origin refs/heads/feat/aws-deploy   # 원격에는 새 커밋이 올라가 있음 → push 자체는 성공
od -c .git/refs/remotes/origin/feat/aws-deploy    # \0만 있음
git fsck --no-dangling                            # 깨진 ref 1개만 보고, 객체는 정상
```

**해결**
```bash
rm .git/refs/remotes/origin/feat/aws-deploy   # 원격 상태의 로컬 사본이라 지워도 안전
git fetch origin feat/aws-deploy              # 다시 생성
git fsck --no-dangling                        # 오류 없음 확인
```

**배운 개념**
- `refs/remotes/origin/*`는 "마지막으로 본 원격 상태"를 적은 로컬 메모. 원격 자체가 아니므로 fetch로 복구 가능
- 반대로 `refs/heads/*`(내 브랜치)가 깨지면 함부로 지우면 안 됨. `git reflog`, `git fsck --lost-found`로 커밋을 찾아 복구
- 오류 메시지가 나와도 실제로 무엇이 실패했는지(push인지, 로컬 기록 갱신인지) 나눠서 확인

---

## 공통으로 얻은 교훈

1. **로컬과 서버는 다르다**: 권한 처리(5), CPU 한도(7), 네트워크 지연(6)은 로컬에서 드러나지 않음. 서버에서 반드시 재검증
2. **측정으로 원인을 좁힌다**: 추측 대신 curl 구간 시간, cgroup CPU, 클라우드 지표로 범위를 줄여감
3. **실패를 숨기지 않는다**: `set -e`, 종료 코드 확인, 성공 메시지만 믿지 않기
4. **비밀 값은 노출되면 교체**: 가능성만으로도 교체가 원칙
5. **작은 비용이 상시 부하가 된다**: 10초마다 1번의 검사도 하루 8,640번
6. **시험 도구와 실제 실행 경로는 다르다**: `dags test`의 재시도(9), 강제 종료 후 남은 상태(10)처럼 시험이 운영에 흔적을 남길 수 있음. 시험 뒤에는 상태를 정리
