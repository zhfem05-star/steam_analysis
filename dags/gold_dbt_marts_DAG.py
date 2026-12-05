"""
dbt Gold 마트 빌드 DAG

DockerOperator로 steam-dbt 컨테이너를 실행하여 dbt 모델을 빌드한다.
dbt 컨테이너는 실행 후 자동 종료 → Airflow와 메모리 완전 격리.

빌드 대상 모델:
  - mart_game_overview      : 게임 종합 정보 (dim + 최신 가격 + 장르)
  - mart_player_daily_avg   : 동접자 일평균
  - mart_discount_analysis  : 할인율 이력 분석

DB 접속 정보는 scheduler 환경 변수(.env)에서 읽어 dbt 컨테이너에 전달한다.
"""

from __future__ import annotations

import os
from datetime import datetime

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

from callbacks.slack_callback import slack_fail_alert

_DBT_CMD_BASE = "dbt run --profiles-dir /usr/app/dbt --project-dir /usr/app/dbt"
_NETWORK = "steam-project_default"   # docker-compose 기본 네트워크명

# scheduler 환경 변수 이름 → dbt profiles.yml의 env_var 이름
_DBT_ENV_MAPPING = {
    "ANALYTICS_DB_HOST": "ANALYTICS_DB_HOST",
    "ANALYTICS_DB_USER": "ANALYTICS_DB_USER",
    "ANALYTICS_DB_NAME": "ANALYTICS_DB_NAME",
    "ANALYTICS_DB_PASSWORD": "DBT_ENV_SECRET_ANALYTICS_DB_PASSWORD",
}


def _dbt_private_env() -> dict[str, str]:
    """
    dbt 컨테이너에 넘길 DB 접속 환경 변수

    - DAG 파싱이 실패하지 않도록 없는 값은 빼고 넘김. 누락 시 dbt가 실행 단계에서 env_var 오류로 실패
    - private_environment로 넘겨 Airflow UI의 렌더링 값과 로그에 남지 않게 함
    """
    return {
        dbt_name: os.environ[source_name]
        for source_name, dbt_name in _DBT_ENV_MAPPING.items()
        if os.environ.get(source_name)
    }

with DAG(
    dag_id="steam_gold_02_dbt_marts",
    description="dbt DockerOperator → Gold 마트 테이블 빌드 (격리 실행)",
    schedule="0 12 * * *",     # 매일 12:00 UTC (Silver + Gold 01 완료 후)
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["steam", "gold", "dbt"],
    default_args={"on_failure_callback": slack_fail_alert},
) as dag:

    # staging 뷰 빌드
    dbt_staging = DockerOperator(
        task_id="dbt_staging",
        image="steam-dbt:latest",
        command=f"{_DBT_CMD_BASE} --select staging",
        network_mode=_NETWORK,
        auto_remove="success",
        docker_url="unix://var/run/docker.sock",
        mount_tmp_dir=False,
        private_environment=_dbt_private_env(),
    )

    # marts 테이블 빌드
    dbt_marts = DockerOperator(
        task_id="dbt_marts",
        image="steam-dbt:latest",
        command=f"{_DBT_CMD_BASE} --select marts",
        network_mode=_NETWORK,
        auto_remove="success",
        docker_url="unix://var/run/docker.sock",
        mount_tmp_dir=False,
        private_environment=_dbt_private_env(),
    )

    dbt_staging >> dbt_marts
