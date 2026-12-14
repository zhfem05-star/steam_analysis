# AWS 이관 계획

2026-11-26 작성. 로컬 Docker Compose 파이프라인을 AWS Lightsail 서버 1대로 옮긴다.
수집 주기·데이터는 [collection_spec.md](collection_spec.md), 요청률 기준은 [api_rate_limits.md](api_rate_limits.md) 참고.

## 1. 결정

| 항목 | 결정 | 근거 |
|---|---|---|
| 위치 | AWS Lightsail, 서울 리전 (ap-northeast-2) | PC를 켜 둘 필요 없음. 같은 사양 중 가장 저렴하고 스냅샷 복구·사양 변경이 쉬움 |
| 범위 | 정기 수집 4개 DAG 전부 서버에서 실행 | 24시간 실행이 필요한 것은 매시 수집 하나라 일별 작업을 같이 두어도 추가 비용 거의 0. 가격은 하루 놓치면 복구 불가 |
| 사양 | **4GB (월 약 $23.5)** | 비용 우선으로 2GB(월 약 $11.8)를 먼저 검토했으나 로컬 실측 최대 1,973MB·유휴 1,568MB로 2GB 가용분(약 1.65GB) 초과 (11절) |
| 실행 구조 | Airflow LocalExecutor, 서버 1대 | 동시 task 최대 2개, 병목은 Steam 요청 제한이라 분산 worker 불필요 |
| 네트워크 | VPC 직접 구성 없음 | 서버 1대라 Lightsail 기본 네트워크로 충분. NAT Gateway(월 약 $43 추정)도 불필요 |
| 접속 | **들어오는 포트 0개, Tailscale 사설망으로 SSH** | PC 해킹·분실 대비. 무료 |
| 객체 저장소 | 1차는 서버 안 SeaweedFS 유지 | 코드 변경 없음. AWS S3 전환은 10절 후속 과제 |
| 조작 방식 | AWS CLI (Claude가 실행), 비용 발생 명령은 실행 전 사용자 확인 | 계정·결제·IAM 사용자·인증 입력은 사용자가 직접 |

### 가격 (2026-11 서울 리전 공식 가격 파일)

| 번들 | 시간당 | 월 (730시간) | 포함 |
|---|---|---|---|
| Linux 2GB (2 vCPU) | $0.01612 | 약 $11.8 | 디스크 60GB, 공인 IPv4, 전송 3TB |
| Linux 4GB (2 vCPU) | $0.03225 | 약 $23.5 | 디스크 80GB, 공인 IPv4, 전송 4TB |

- 신규 계정 무료 플랜 크레딧이 Lightsail에 적용되는지는 계정 생성 시 확인

### 검토 후 제외한 방식

| 방식 | 제외 이유 |
|---|---|
| 매시 수집만 클라우드, 일별은 로컬 저녁 실행 | 현재 구조 그대로면 서버 크기가 같아 절약 없음. 가볍게 다시 만들면 관리 목록 동기화·Kafka 예외가 생김. PC를 못 켠 날 가격 손실 |
| Lambda로 매시 수집 | 15분 실행 한도(순차 호출 약 4,500건), 공용 IP로 Steam 요청 제한 공유 가능성 |
| 라즈베리 파이 | 내구성 있는 SSD 비용(약 40만 원)이 Lightsail 약 1~3년치. ARM 이미지 재빌드 필요 |
| EC2 + SSM Session Manager | 들어오는 포트 0개·키 없는 접속은 가장 깔끔하지만 월 약 $40~44 (t3a/t3.medium + EBS + IPv4). 비용 우선으로 제외 |
| bastion(중개 서버) | PC가 해킹되면 bastion 키도 같이 유출되어 효과가 없음. 서버·비용만 늘어남 |
| Celery·Kubernetes 분산 실행 | 컨테이너·클러스터 비용 증가. 기존 `terraform/`(GKE)은 이 설계의 잔재 |

## 2. 목표 구성

```text
Lightsail 4GB (Ubuntu 24.04 LTS, 고정 IP)
├─ Lightsail 방화벽: 들어오는 포트 전부 닫음
├─ Tailscale (사설망, SSH·Airflow UI 접속 경로)
├─ Docker Compose
│  ├─ airflow-scheduler   (LocalExecutor, dbt DockerOperator용 docker.sock)
│  ├─ airflow-webserver   (평소 중지, 필요할 때만 기동해 메모리 여유 확보)
│  ├─ airflow-postgres    (메타DB)
│  ├─ analytics-postgres  (분석 DB)
│  ├─ kafka               (KRaft 단일 브로커, 힙 상한)
│  └─ seaweedfs           (steam-raw 등 S3 호환 버킷)
├─ swap 2GB (메모리 순간 초과 대비)
└─ Lightsail 자동 스냅샷 (매일, 7개 보관)
```

- 컨테이너 포트는 모두 `127.0.0.1`에만 바인딩. 방화벽 설정이 실수로 바뀌어도 DB·UI가 외부에 노출되지 않게 함
- 분석 DB 복제본(`analytics-postgres-replica`)은 서버에서 실행하지 않음. 백업은 스냅샷과 `pg_dump`로 대체
- Airflow 동시 실행 상한: `AIRFLOW__CORE__PARALLELISM=4`, `AIRFLOW__CORE__MAX_ACTIVE_TASKS_PER_DAG=2`

## 3. 보안

| 위험 | 대응 |
|---|---|
| 인터넷에서 서버로 무차별 접속 | Lightsail 방화벽에서 22번 포함 전부 닫음. 접속은 Tailscale 사설망 안에서만 |
| PC 해킹으로 키·인증 유출 | Tailscale 로그인 계정에 MFA, 의심 시 관리 페이지에서 PC를 사설망에서 즉시 제거. SSH 키에 암호 설정, 서버는 비밀번호 로그인 비활성 |
| PC 고장·분실 | 다른 기기에서 Lightsail 콘솔 로그인 → 방화벽 22번을 잠시 열고 브라우저 SSH로 복구 |
| AWS 계정 탈취·악용 (가장 큰 위험) | 루트 계정 MFA·평소 미사용, CLI용 IAM 사용자는 Lightsail·예산 권한만, 예산 알림 |
| 서버 안 비밀 값 | Steam API key·Slack webhook은 서버 `.env`(권한 600)에만. 유출 시 재발급 |
| 공개 저장소의 하드코딩 값 | Fernet 키·DB·관리자 비밀번호를 `.env`로 이동 (5절) |
| 보안 패치 | `unattended-upgrades` 자동 적용 |

## 4. 사전 준비

### 사용자

1. AWS 계정 생성, 결제 수단 등록, 루트 계정 MFA 설정
2. IAM 사용자 생성 (콘솔 로그인 불필요, access key만)
   - 권한: Lightsail 전체(`lightsail:*`), 예산(`budgets:*`)
   - 루트 계정 access key는 만들지 않음
3. 이 PC 터미널에서 `aws configure` 직접 실행 (region `ap-northeast-2`, output `json`)
   - access key·secret은 채팅에 붙여 넣지 않음
4. Tailscale 계정 생성 (MFA 있는 로그인 수단 사용), 이 PC에 Tailscale 설치·로그인
5. 서버용 Tailscale 인증 키(1회용, 만료 짧게) 발급 → 서버 설정 단계에서 직접 입력 또는 안전한 경로로 전달

### Claude

1. AWS CLI v2 설치 (`winget install Amazon.AWSCLI`, 사용자 승인 후)
2. `aws sts get-caller-identity`로 인증 확인. 출력의 계정 ID는 대화에 노출하지 않음

## 5. 저장소 변경 (서버 배포 전)

브랜치 `feat/aws-deploy` (`feat/player-watchlist`에서 분기)

| 변경 | 이유 | 상태 |
|---|---|---|
| Fernet 키·DB 비밀번호·관리자 계정을 `.env`에서만 읽기 (`${변수:?}`, 기본값 없음) | 기존 `docker-compose-local.yml` 하드코딩. 공개 저장소라 서버에서 그대로 쓰면 안 됨. 값이 없으면 기동 거부 | 완료 |
| `.env.example` 추가 | 저장소에 없었음. MinIO 항목 제거, `S3_ACCESS_KEY`·`S3_SECRET_KEY` 포함, 값은 비움 | 완료 |
| 포트 `127.0.0.1` 바인딩 (로컬 compose) | 외부 노출 차단. 로컬도 `localhost` 접속은 그대로 | 완료 |
| Kafka 이미지 `apache/kafka:4.3.1` 고정 | 재배포 시 예고 없는 버전 변경 방지 | 완료 |
| Kafka `KAFKA_HEAP_OPTS=-Xmx256m -Xms256m` | 기본 1GB 고정. 11절 테스트에서 컨테이너 약 500MB로 정상 동작 | 완료 |
| Kafka `KAFKA_LOG_DIRS=/var/lib/kafka/data` | 기본값 `/tmp/kafka-logs`가 볼륨 밖이라 재생성 시 토픽·offset 유실. 재생성 후 토픽 유지 확인 | 완료 |
| Airflow `PARALLELISM=4`, `MAX_ACTIVE_TASKS_PER_DAG=2` | 메모리 급증 방지 | 완료 |
| Python 패키지를 `airflow/Dockerfile`에 버전 고정 설치 | 기존 `_PIP_ADDITIONAL_REQUIREMENTS`는 기동마다 설치. scheduler healthy까지 수 분 → 21초 | 완료 |
| 서버용 override `docker-compose-server.yml` | 상시 서비스 `restart: unless-stopped`, replica·webserver를 profile(`replica`·`ui`)로 기본 실행 제외 | 완료 |
| 로그 정리 DAG `maintenance_01_log_cleanup` | 매일 03:20 UTC, 보관 기간(Variable `log_retention_days`, 기본 14일) 지난 로그와 빈 디렉터리 삭제. 최근 1시간 안에 생긴 빈 디렉터리는 보존 | 완료 |
| dbt `profiles.yml` DB 계정 하드코딩 | `env_var`로 변경, DAG가 `ANALYTICS_DB_*`를 DockerOperator `private_environment`로 전달 (비밀번호는 `DBT_ENV_SECRET_` 접두사로 dbt 로그에서 가림). dbt DAG 자체는 7단계 재작성 대상이라 서버에서 일시정지 유지 | 완료 (2026-12-06) |
| Kafka 보존 기간 48시간 (서버 override `KAFKA_LOG_RETENTION_HOURS=48`, `KAFKA_LOG_ROLL_HOURS=24`) | 기본 7일 보존이지만 Kafka는 같은 DAG 실행 안에서 S3로 옮기는 중간 버퍼. 삭제는 닫힌 세그먼트 단위라 roll 주기(기본 7일)도 함께 줄여야 적용됨. 실제 보관 48~72시간 | 완료 (2026-12-09) |
| GCP용 `terraform/` 정리 | 현재 계획과 무관한 GKE 설정. 삭제 또는 Lightsail용으로 재작성 | 미정 |
| 배포·운영 절차 문서 `docs/aws_operations.md` | 접속, 배포, 백업, 복구 절차. 실제 서버 구성 후 작성 | 대기 |

- 로컬 환경도 같은 변경을 받음. 2026-11-26 로컬 재생성 후 전 컨테이너 healthy, 오프라인 테스트 100 passed, ruff 통과, DAG import 오류 0
- Windows Docker Desktop에서 `docker compose build`가 bake 권한 오류로 실패 → `docker build -t steam-airflow:latest airflow`로 빌드. 서버(Linux)에서는 compose build 사용 예정
- Compose 프로젝트명: dbt DAG가 네트워크 `steam-project_default`를 가정하므로 서버는 `-p steam-project`로 실행 (로컬 기존 컨테이너는 `steam_analysis`)

## 6. 이관 절차

| 단계 | 작업 | 실행 | 비용 |
|---|---|---|---|
| 1 | ~~로컬 2GB 메모리 제한 테스트로 사양 결정 (11절)~~ 완료: 4GB | Claude | 없음 |
| 2 | ~~5절 저장소 변경~~ 완료 (dbt·terraform·운영 문서 제외) | Claude | 없음 |
| 3 | ~~월 예산 알림 설정~~ 완료: `steam-monthly-30usd` ($30, 실제 80%·예상 100% 초과 시 메일) | Claude | 없음 |
| 4 | ~~Lightsail SSH 키 생성 (암호 설정)~~ 완료: `~/.ssh/steam-lightsail`, Lightsail 키 페어 `steam-lightsail`로 등록 | 사용자·Claude | 없음 |
| 5 | ~~번들·블루프린트 ID 조회~~ 완료: `medium_3_0` (IPv4 포함, IPv6 전용 번들은 Steam API·Docker Hub 접속 위험으로 제외), `ubuntu_24_04` | Claude | 없음 |
| 6 | ~~**서버 생성**~~ 완료 (2026-12-05): `steam-server`, 서울 a 영역. 방화벽은 22번만 작업 PC 공인 IP(/32)로 임시 허용, 80번 닫음 | Claude, **사용자 확인 후** | 월 약 $23.5 시작 |
| 7 | ~~고정 IP 할당·연결~~ 완료: `steam-server-ip` | Claude | 연결 상태면 무료 |
| 8 | ~~서버 초기 설정~~ 완료: 패키지 업데이트, swap 2GB(swappiness 10), Docker Engine·Compose(컨테이너 로그 20MB×3), Tailscale 설치·등록(`steam-server`), SSH 비밀번호·root 로그인 차단 | Claude (설정 중에만 22번 임시 개방) | 없음 |
| 9 | ~~Tailscale 경유 SSH 확인 후 **방화벽 22번 닫기**~~ 완료: 공개 포트 0개, 공인 IP로 SSH 시 timeout 확인. 서버 Tailscale 키 만료 해제는 미정 | Claude | 없음 |
| 10 | ~~자동 스냅샷 활성화~~ 완료: 매일 18:00 UTC(03:00 KST), 최근 7개 보관 | Claude, 사용자 확인 후 | 스냅샷 용량 과금 (소액) |
| 11 | ~~저장소 clone, 서버 `.env` 생성~~ 완료: `~/steam_analysis`. 비밀번호·Fernet·S3 키는 서버에서 새로 생성, Steam·Slack·Snowflake 키와 계정 이름만 로컬에서 복사 (권한 600) | Claude | 없음 |
| 12 | ~~이미지 빌드, `airflow-init`, 전체 기동~~ 완료. **기동 전 `sudo chown -R 50000:0 logs`** (Docker가 root 소유로 만든 `logs`에 Airflow UID 50000이 못 써서 init 실패) | Claude | 없음 |
| 13 | ~~데이터 이전 (7절)~~ **하지 않음** (2026-12-06 결정): 서버는 빈 DB에서 새로 수집, 로컬 DB는 그대로 보존. 관리 목록은 첫 전체 스캔(약 7일) 동안 다시 구성됨 | - | 없음 |
| 14 | 검증 (8절) — **진행 중**, 남은 항목은 12절 | Claude | 없음 |
| 15 | ~~서버 정기 DAG unpause~~ 완료 (2026-12-06), 로컬은 계속 일시정지 | Claude, 사용자 확인 후 | 없음 |

## 7. 데이터 이전

> 2026-12-06 결정으로 실행하지 않음. 서버는 빈 DB에서 새로 수집하고 로컬 DB는 보존. 아래는 원래 계획 기록용

| 대상 | 방식 | 필요 여부 |
|---|---|---|
| 분석 DB (`steam_analytics`, 현재 402MB) | 로컬 `pg_dump -Fc` → SSH 복사 → 서버 `pg_restore` | 필수. `player_watchlist` 스캔 일정, 가격·리뷰 요약 구간, `silver_snapshot_log` 포함 |
| SeaweedFS 원본 (`steam-raw`, 현재 약 16MB) | 로컬 버킷 내용을 받아 서버 버킷에 업로드 | 선택. 재처리용 원본 보관 목적 |
| Airflow 메타DB | 옮기지 않음 | 실행 기록만 있음. 연결·Variable은 환경 변수로 자동 등록, 임시 Variable은 삭제 상태 |

- 테스트 스냅샷 이름 충돌(`app_list 20261122T060000`, `store_prices 20261122T183000`·`20261123T183000`)은 해당 예약 날짜가 지나 해소됨. 이후 예약 실행의 스냅샷 이름은 11-25 이후 날짜라 충돌 없음
- `silver_snapshot_log`의 순서 역전 차단은 실제 수집 시각 기준이라 이전 후 새 스냅샷이 정상 적용됨

## 8. 검증 (unpause 전)

| 검증 | 방법 | 기준 |
|---|---|---|
| 컨테이너 | `docker compose ps`, 메모리 `docker stats` | 전부 healthy, swap 사용 지속 증가 없음 |
| 외부 노출 | 다른 네트워크에서 고정 IP로 22·8080·5434 접속 시도 | 전부 연결 불가 |
| S3·Kafka 연결 | `s3_storage_smoke_test` DAG 수동 실행 | 성공 |
| **서버 IP에서 Steam API** | 동접자 API 소량(예: 300건, 초당 5건) 호출 | 429·403 0건. 데이터센터 IP는 집 IP와 다르게 제한될 수 있어 반드시 확인 |
| 매시 수집 | `steam_players_01_hourly` 1회 수동 실행 (기준 시각은 현재 정시: 슬롯과 실행 차이 45분 초과 시 거부) | 빈 DB 기준 top 100 적재, 관리 목록 고정 등록 |
| 가격·게임 목록 | 수동 실행 대신 unpause 후 첫 예약 실행 결과 확인 (CPU 크레딧 보호) | 성공, `dim_apps`·가격 구간 적재, 실행 중 CPU 크레딧 0 도달 여부 |
| 재부팅 | `sudo reboot` 후 확인 | 컨테이너·Tailscale 자동 기동, scheduler healthy |
| Slack 알림 | 일부러 실패하는 task 1회 | 알림 수신 |
| CPU 크레딧 | `BurstCapacityPercentage`, `CPUUtilization` 지표 | 유휴 시 20% 미만, 크레딧이 줄지 않고 유지·증가 |

### 검증 결과 (2026-12-05~06)

| 검증 | 결과 |
|---|---|
| 컨테이너 | 전부 healthy, 사용 메모리 약 1.5GB / 3.8GB, swap 미사용 |
| 외부 노출 | 공인 IP로 22·8080·5432·5434·9094·8333 전부 차단 |
| S3·Kafka 연결 | `s3_storage_smoke_test` 성공 |
| 서버 IP에서 Steam API | 300건 429·403 0건. 처음 p95 2.08초 → Hook `requests.Session` 적용 후 0.41초 |
| 매시 수집 | 18:00 UTC 슬롯 12초에 성공, top 100 적재·관리 목록 활성 100 |
| CPU | 유휴 1.9코어로 한도(0.4코어) 초과 발견 → 서버 override 조정 후 0.08코어. 크레딧 0%에서 회복 중 |
| dbt 접속 | `profiles.yml` env_var 전환 후 서버에서 `dbt debug` 접속 성공 |
| 재부팅 | 32초 후 복귀, 서비스·컨테이너 자동 기동 |
| Slack 알림 | 실패 시 알림 전송 확인 (HTTP 200) |
| 가격·게임 목록 | unpause 후 첫 예약 실행으로 확인 (12절) |

문제 원인과 해결 과정은 [troubleshooting_aws_deploy.md](troubleshooting_aws_deploy.md)에 정리

## 9. 운영

| 항목 | 방법 |
|---|---|
| 배포 | 서버에서 `git pull` 후 `docker compose up -d --build`. DAG·plugin은 볼륨 마운트라 pull만으로 반영 |
| Airflow UI | 필요할 때 webserver 기동 → Tailscale 주소로 접속 → 끝나면 중지 |
| 실패 알림 | 기존 Slack 콜백 (`SLACK_WEBHOOK_URL`) |
| 백업 | Lightsail 자동 스냅샷 매일, 주 1회 `pg_dump` 파일을 로컬로 내려받기 |
| 디스크 | 월 1회 `df -h` 확인(12절 디스크 기준값과 비교). 볼륨별은 `docker system df -v`. 급할 때 빌드 캐시 `docker builder prune`(약 3GB) |
| 비용 | 예산 알림 + 월 1회 Billing 확인 |
| Tailscale 끊김 복구 | 서버 키 만료 등으로 사설망 접속 불가 시: CLI로 22번을 작업 PC 공인 IP(/32)에만 임시 개방(`put-instance-public-ports`) → 공인 IP로 SSH → `sudo tailscale up` 재인증 → 22번 다시 닫기 |

### 롤백

- 서버 장애가 길어지면 로컬에서 재가동: 서버 `pg_dump` → 로컬 복원 → 로컬 DAG unpause
- 서버와 로컬이 동시에 수집하지 않도록 한쪽은 항상 일시정지
- 서버 삭제는 사용자 확인 후에만. 삭제 전 최종 스냅샷 또는 `pg_dump` 보관

## 10. 후속 과제

| 과제 | 시점 |
|---|---|
| 2GB(월 약 $11.8) 축소 재검토 | scheduler 메모리 절감 후 11절 방식으로 재측정. 2GB 번들도 CPU 한도가 있으므로 크레딧 지표도 함께 확인 |
| SeaweedFS → AWS S3 전환 | 서버 디스크와 별개인 원본 보관이 필요해질 때. 버킷 이름이 전역 고유여야 해서 `plugins/hooks/s3_hook.py`의 고정 버킷명을 설정값으로 변경 필요 |
| 동시 호출 전환 | 매시 개별 호출 약 5,000건 초과 시 ([api_rate_limits.md](api_rate_limits.md) 7절). `requests.Session`은 스레드별 Hook으로 분리 |
| 로컬 분석 DB 비밀번호 교체 | 예전 값이 공개 저장소 기록에 남아 있음. 로컬 Docker 기동 시 `ALTER ROLE`과 `.env` 동시 변경 |
| 서버 Tailscale 키 만료 해제 여부 | 미정. 해제하지 않으면 약 180일 후 재인증 필요 (9절 복구 절차) |
| `feat/aws-deploy` → `main` PR | 12절 완료 후 |

## 11. 진행 기록

| 날짜 | 내용 |
|---|---|
| 2026-11-25 | 서울 리전 가격 조사, 로컬 유휴 메모리 실측 (합계 약 1.9GB: webserver 639MB, scheduler 594MB, kafka 416MB, seaweedfs 145MB, postgres 2개 70MB) |
| 2026-11-26 | Lightsail·LocalExecutor·Tailscale 접속 결정, EC2+SSM·bastion·분산 실행 제외. 브랜치 `feat/aws-deploy` 생성 |
| 2026-11-26 | 로컬 2GB 메모리 제한 테스트: 최대 1,973MB로 2GB 부족, 4GB로 결정. Kafka 로그 디렉터리 문제 발견 (아래) |
| 2026-11-26 | 5절 저장소 변경 적용·로컬 검증 (비밀 값 `.env` 이동, 포트 127.0.0.1, Kafka 고정·힙·로그 경로, 패키지 이미지 고정, 서버 override, 로그 정리 DAG) |
| 2026-12-05 | 6절 3~9단계 완료: 예산 알림, SSH 키, 서버 생성·고정 IP, 초기 설정, Tailscale 접속 확인 후 공개 포트 0개 |
| 2026-12-05 | 10~12단계 완료: 자동 스냅샷, clone·서버 `.env`, 기동. 13단계(데이터 이전)는 하지 않기로 결정 |
| 2026-12-06 | 남은 검증 완료(CPU 크레딧 회복, 재부팅, Slack 알림), 서버 정기 DAG 5개 unpause |
| 2026-12-06 | 첫 실행 성공(게임 목록 204,152개, 가격 구간 203,264개, 매시 11:00 슬롯). 멈춘 시험 run 2건 정리. 서버 운영 시작 |
| 2026-12-09 | 디스크 사용량 측정(77GB 중 12GB, 16%). Kafka 보존 7일 → 48시간·roll 24시간으로 줄여 서버 Kafka만 재생성 |
| 2026-12-05~06 | 14단계 검증 중 발견·수정: Steam API 연결 재사용, CPU 버스트 한도 초과(서버 override 조정), init 실패 숨김(`set -e`), 리뷰 연산자 `start_date` 충돌, dbt 비밀번호 하드코딩. 커밋 `064404a`·`9e22c45` push |

### 로컬 2GB 메모리 제한 테스트

- 목적: 2GB 서버에서 OS·Docker 몫(약 250~300MB)을 뺀 약 1.65GB 안에서 파이프라인이 도는지 확인
- 방법: 컨테이너별 메모리 상한(swap 없음)을 건 상태에서 `airflow dags test`로 실제 API 실행, `docker stats` 2초 간격 기록. webserver는 띄우지 않음
- 설정: Kafka 힙 `-Xmx256m -Xms256m`, Airflow `PARALLELISM=4`·`MAX_ACTIVE_TASKS_PER_DAG=2`, SeaweedFS `GOMEMLIMIT=240MiB`

#### 1차 상한에서 실패

| 컨테이너 | 상한 | 결과 |
|---|---|---|
| seaweedfs | 180MB | 161MB에서 GC 과부하로 응답 지연, healthcheck 실패 → 300MB·`GOMEMLIMIT`로 해결 |
| airflow-scheduler | 800MB | 유휴 565MB + 가격 task 시작 30초 만에 OOM 강제 종료 |
| kafka | 400MB | 가격 20만 건 발행 중 395MB를 넘어 OOM 종료. 힙(256MB) 외 네트워크 버퍼·메타데이터 메모리 사용 |

#### 실측 최대 메모리 (scheduler 1,400MB·kafka 800MB로 올린 뒤)

| 구간 | scheduler | kafka | analytics-postgres | seaweedfs | airflow-postgres | **합계 최대** |
|---|---|---|---|---|---|---|
| 가격 (20.2만 건) | 1,000MB | 476MB | 142MB | 158MB | 35MB | **1,680MB** |
| 게임 목록 (20.3만 건) | 1,068MB | 476MB | 161MB | 159MB | 33MB | **1,797MB** |
| 매시 수집 + 스캔 동시 시작 | 1,213MB | 490MB | 167MB | 158MB | 34MB | **1,973MB** |
| 스캔 단독 (3,000건) | 1,011MB | 500MB | 170MB | 162MB | 35MB | 1,813MB |
| 실행 후 유휴 | 789MB | 494MB | 163MB | 162MB | 36MB | 1,568MB |

- 전 구간 성공: 가격 201,637건 발행·구간 갱신, 게임 목록 202,517건, 매시 401건(개별 301건, 실패·429 0), 스캔 3,000건(실패·429 0)
- 실행 후에도 scheduler가 789MB로 남아 유휴 합계가 1.5GB대
- `airflow dags test`는 task를 한 프로세스에서 실행. 실제 LocalExecutor는 task마다 감독 프로세스가 추가되어 실측보다 커질 수 있음

#### 결론: 4GB 필요

- 2GB 서버 가용 약 1.65GB 대비 최대 1,973MB, 유휴 1,568MB. swap 2GB를 두어도 평소부터 swap을 계속 쓰는 상태가 되어 매시 수집이 느려지거나 OOM으로 슬롯을 잃을 위험
- 4GB(가용 약 3.6GB)는 최대치 대비 1.6GB 이상 여유
- 2GB 재검토는 scheduler 메모리 절감(DAG 파싱 프로세스 축소 등) 후 10절 후속 과제로

#### 테스트 중 발견한 기존 설정 문제 (5절에 반영)

| 문제 | 영향 | 조치 |
|---|---|---|
| Kafka 로그 디렉터리가 기본값 `/tmp/kafka-logs` | 마운트한 볼륨(`/var/lib/kafka/data`)을 쓰지 않아 컨테이너 재생성 때마다 토픽·consumer offset 유실 | `KAFKA_LOG_DIRS=/var/lib/kafka/data` |
| Kafka 기본 힙 `-Xmx1G -Xms1G` | 기동 즉시 힙 1GB 확보 | `KAFKA_HEAP_OPTS=-Xmx256m -Xms256m`, 컨테이너 메모리 약 500MB |
| SeaweedFS 메모리 상한 근처 GC 과부하 | 응답 지연·healthcheck 실패 | 상한을 둘 때 `GOMEMLIMIT`을 상한의 80% 정도로 |

#### 부수 효과

- 이번 스캔·재배분으로 로컬 DB의 매시 수집 대상이 399개 → 2,107개(예산 2,000 + 고정 107)로 늘어남. 서버로 이전할 데이터에 그대로 포함
- 스캔 실제 속도는 초당 약 3.7건 (3,000건 13.6분). 비인기 게임 응답이 느려 순차 호출 기준 초당 5건에 못 미침. 하루 30,000건이면 약 2시간 15분
- 임시 Variable `player_scan_max_per_run`은 테스트 후 삭제

## 12. 다음 할 일

현재 상태 (2026-12-06 20:15 KST): **서버에서 정기 수집 운영 중**, 로컬은 전부 일시정지.
다음 작업은 아래 1)부터 순서대로. 서버 접속은 Tailscale IP로 SSH

### 0) 작업 시작 전 준비

- PC 재부팅 후에는 ssh-agent가 꺼져 있음 → `Start-Service ssh-agent` (등록한 키는 유지됨). 자동 시작은 관리자 PowerShell에서 `Set-Service ssh-agent -StartupType Automatic`
- Slack에 밤사이 실패 알림이 왔는지 먼저 확인

### 1) 다음 작업 때 확인 (첫 하루 운영 결과)

| 순서 | 확인 | 기준 | 방법 |
|---|---|---|---|
| 1 | 동접자 스캔 첫 정상 실행 (21:00 UTC = 06:00 KST) | `sync_watchlist`로 `dim_apps` 약 20만 게임이 `player_watchlist`에 등록, 첫 스캔 최대 30,000건, `rebalance` 후 활성 게임 증가 | `dags list-runs`, `player_watchlist` 건수·활성 수 |
| 2 | 스캔 소요 시간·CPU | 30,000건 × 초당 5건 ≈ 100분. 실행 중 `BurstCapacityPercentage`가 0까지 떨어지지 않음 | Lightsail 지표 |
| 3 | 가격 두 번째 실행 (18:30 UTC = 03:30 KST) | 값이 같은 게임은 `last_seen_at`만 갱신, 바뀐 게임만 새 구간. 열린 구간이 게임당 1개 | `fact_price_intervals` 열린 구간 수 ≈ 게임 수 |
| 4 | 게임 목록 두 번째 실행 (06:00 UTC = 15:00 KST) | 급감 차단 없이 성공, 신규·삭제 게임 반영 | `dim_apps` |
| 5 | 매시 수집 | 매 정시 슬롯 적재, 소요 시간이 관리 목록 증가에 맞춰 늘어나는지 | `fact_player_counts` 슬롯별 건수, run 소요 시간 |
| 6 | 서버 자원 | 메모리 2.5GB 이하, swap 사용 지속 증가 없음, 디스크 증가량 | `free -m`, `df -h`, `docker stats` |

### 2) 1주 관찰 (~2026-12-13)

- 첫 전체 스캔 완료(약 7일) 후 관리 목록 활성 수가 예산(2,000 + 고정 대상) 근처에서 안정되는지
- 활성 약 2,100개일 때 매시 수집 소요 시간 (예상 약 10분, `requests.Session` 적용 후 실측 기준)
- CPU 크레딧이 하루 단위로 줄지 않는지
- 일별 디스크 증가량: 아래 디스크 기준값(2026-12-09)과 비교해 하루 증가량과 80GB 도달 시점 추정
- Kafka 보존 단축 적용 확인: 2026-12-11 이후 `steam.prices-0` 등 토픽 디렉터리에 2일보다 오래된 세그먼트가 남지 않고 Kafka 볼륨 실사용량이 늘지 않는지 (`sudo du -sh` 볼륨 경로)
- 자동 스냅샷이 매일 생성되고 7개를 넘으면 오래된 것부터 지워지는지 (`aws lightsail get-auto-snapshots --resource-name steam-server`)

### 3) 정리 작업

| 작업 | 시점·비고 |
|---|---|
| `feat/aws-deploy` → `main` PR | 1)의 첫 하루 결과 확인 후 |
| 운영 문서 `docs/aws_operations.md` 작성 | 접속, 배포(`git pull` 후 compose 명령), 백업(스냅샷·`pg_dump`), 복구, 이 절의 주의 사항을 옮김 |
| 주 1회 `pg_dump` 로컬 보관 방법 정하기 | 9절 백업 항목. 수동 또는 스크립트 |
| 로컬 분석 DB 비밀번호 교체 | 10절. 로컬 Docker 기동 시 |
| 서버 Tailscale 키 만료 해제 여부 결정 | 10절. 해제 안 하면 약 180일 후 재인증 (9절 복구 절차) |
| GCP용 `terraform/` 정리 여부 결정 | 5절 미정 항목 |
| 파이프라인 5단계(on-demand 리뷰) 재개 | 이관 정리 후 |

### 완료 기록 (2026-12-06)

| 작업 | 결과 |
|---|---|
| CPU 크레딧 회복 확인 | 2.9% → 약 50%, 유휴 CPU 5.7% (한도 20%) |
| 재부팅 시험 | 32초 후 SSH 복귀, Docker·tailscaled·컨테이너 5개·swap 자동 기동 |
| Slack 실패 알림 | 매시 DAG를 3시간 전 슬롯·`retries=0`으로 `dag.test()` → Slack 200 응답 2건 |
| 정기 DAG unpause (10:57 UTC) | 매시 동접자·게임 목록·가격·동접자 스캔·로그 정리 5개. 로컬은 일시정지 유지 |
| 첫 실행 | 켜자마자 직전 구간 1회씩 실행(`catchup=False`): 게임 목록 2분·204,152개, 가격 6분·구간 203,264개, 스캔은 게임 목록보다 먼저 돌아 대상 없음, 로그 정리 성공 |
| 매시 수집 | 11:00 슬롯 top100 100건 + 개별 11건 (멈춘 시험 run 정리 후 11:12 시작) |
| 자원 | 실행 중에도 CPU 크레딧 52.9%로 증가, 메모리 1.75GB, swap 0 |

### 디스크 기준값 (2026-12-09 14:40 UTC, 운영 3일차)

루트 디스크 77GB 중 12GB 사용(16%), 여유 65GB

| 항목 | 크기 | 비고 |
|---|---|---|
| Docker 이미지 | 5.1GB | 정리 가능 0.7GB |
| Docker 빌드 캐시 | 2.9GB | 전부 정리 가능 |
| Kafka 볼륨 | 500MB | `docker system df` 표시는 1.7GB: 세그먼트마다 미리 잡는 인덱스 파일(10MB×2)이 겉보기 크기에만 포함. 실사용은 `sudo du -sh` 기준 |
| analytics-postgres (실버·골드) | 324MB | 가격·리뷰 요약 첫 적재 포함 |
| airflow-postgres | 70MB | |
| Airflow 로그 | 51MB | 로그 정리 DAG가 14일 보관 |
| SeaweedFS (브론즈 parquet) | 46MB | |

- Kafka 토픽별: prices 257MB, app_list 146MB, players 29MB, player_scan 19MB, 클러스터 메타데이터 50MB. 세그먼트가 하나뿐이라 기본 설정(roll 7일)에서는 7일 이상 삭제되지 않는 상태였음 → 5절 보존 단축

### 서버 작업 시 주의

- Compose 명령은 항상 `docker compose -p steam-project -f docker-compose-local.yml -f docker-compose-server.yml ...`
- `up -d` 때마다 `airflow-init`도 다시 실행됨 (초기화·관리자 생성은 반복해도 안전)
- DAG 파일 변경은 scheduler 재파싱 주기 때문에 최대 10분 뒤 반영
- 무거운 수동 실행(가격·게임 목록 전체 순회)은 CPU 크레딧을 확인한 뒤 실행
- 매시 수집 수동 시험은 기준 시각을 **현재 정시**로: 슬롯과 실행 차이 45분 초과 시 거부
- `airflow dags test`는 재시도 횟수가 늘지 않아 실패 시 UP_FOR_RETRY를 무한 반복 → 실패 시험은 `retries=0`으로 `dag.test()`
- `dags test`를 중간에 강제 종료하면 그 run이 `running`으로 남아 `max_active_runs=1` DAG의 예약 실행을 막음 → 종료 후 해당 run을 failed로 정리
- 서버 공인 IP·Tailscale IP는 공개 저장소 문서에 적지 않음
- 2026-12-09 `docker-compose-server.yml`은 push 전에 scp로 먼저 반영함 → 다음 `git pull` 전 서버에서 `git checkout -- docker-compose-server.yml`로 되돌린 뒤 pull (내용은 커밋과 같음)
