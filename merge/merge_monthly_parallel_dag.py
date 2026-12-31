import json
import logging
import subprocess
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import timedelta

import pendulum
from airflow.exceptions import AirflowException, AirflowFailException, AirflowSkipException
from airflow.providers.http.hooks.http import HttpHook
from airflow.sdk import Variable, WeightRule, dag, get_current_context, task, task_group
from livy import SessionState
from requests import Session

from common.alarm_wrapper import send_alarm
from common.impyla_wrapper import impala_query
from common.livy_wrapper import create_livy_batch, get_livy_batch_by_id, get_livy_batch_id_by_name
from common.postgres_wrapper import postgres_query

log = logging.getLogger(__name__)


def dag_failure_alarm(context):
    dag_id = context["dag"].dag_id
    message = f"{dag_id} 작업에 실패하였습니다."
    send_alarm(context, message=message)


pg_conn_id = "postgres_db"
base_impala_cluster = "cluster1"
livy_cluster = "cluster2"
livy_queue = "impalaetl"
impala_refresh_variable = "impala_refresh_flags"
merge_pyspark_script = "hdfs://path1.com/impala/merge/script_small_files_merge.py"
merge_workspace_path = "hdfs://path1.com/impala/merge"


DOMAIN_PATH_MAP = {
    "path1": "hdfs://path1.com/impala",
    "path2": "hdfs://path2.com/impala",
    "path3": "hdfs://path3.com/impala"
}

retry_count = 3
retry_delay_seconds = 60

refresh_api_retries = 3
refresh_api_retry_sleep_seconds = 5
refresh_api_timeout_seconds = 60
count_retries = 3
count_retry_sleep_seconds = 30
livy_register_wait_seconds = 5

# DAG run 1개 기준의 동시 실행 수. 다른 DAG와는 공유되지 않는다.
livy_max_active = 5
swap_max_active = 20

# Airflow UI에서 map index 대신 표시할 이름. 태스크 안에서 _set_map_label()로 지정하고, 없으면 map index를 표시한다.
map_label_template = "{{ map_label | default(ti.map_index) }}"


def _set_map_label(label):
    get_current_context()["map_label"] = label


def _hdfs(*args, check=False):
    """hdfs dfs 명령을 실행한다. check=True면 실패 시 subprocess.CalledProcessError를 올린다."""
    return subprocess.run(["hdfs", "dfs", *args], capture_output=True, text=True, check=check)


def _hdfs_count(path):
    """
    hdfs dfs -count 결과를 {경로: {"file_cnt": int, "size_bytes": int}}로 반환한다.
    glob 경로면 여러 항목을 반환한다. 조회에 실패하면 경고 로그 후 빈 dict를 반환한다.
    """
    stats = {}
    try:
        result = _hdfs("-count", path)
        if result.returncode != 0:
            log.info(f"파일 통계 측정 실패: {path}: {result.stderr.strip()}")
            return stats
        for line in result.stdout.strip().splitlines():
            parts = line.split()
            if len(parts) < 4:
                continue
            stats[parts[3]] = {"file_cnt": int(parts[1]), "size_bytes": int(parts[2])}
    except Exception as e:
        log.info(f"파일 통계 측정 실패: {path}: {e}")
    return stats


def _partition_spec(partition_dict):
    """manifest 파티션 dict를 Impala partition spec 문자열로 변환한다. 예: dt='2024-01-01',hour='00'"""
    return ",".join(f"{key}='{value}'" for key, value in partition_dict.items())


@task(retries=retry_count, retry_delay=timedelta(seconds=retry_delay_seconds))
def load_refresh_flags_task():
    try:
        refresh_flags = Variable.get(impala_refresh_variable, deserialize_json=True)
    except Exception as e:
        raise AirflowFailException(f"Variable '{impala_refresh_variable}' 로드 실패: {e}")

    result = {item["cluster"]: item["flag"] for item in refresh_flags}

    active = [cluster for cluster, flag in result.items() if flag]
    inactive = [cluster for cluster, flag in result.items() if not flag]
    log.info(f"refresh 대상 클러스터: {active}")

    if inactive:
        log.info(f"refresh 비활성 클러스터 (skip): {inactive}")

    return result


@task(retries=retry_count, retry_delay=timedelta(seconds=retry_delay_seconds))
def load_table_config_task(config_variable):
    """실행 시점에 테이블 목록을 읽는다. 실행 중 Variable을 바꿔도 진행 중인 DAG run에는 영향이 없다."""
    table_config_list = Variable.get(config_variable, deserialize_json=True, default=[])
    log.info(f"병합 대상 테이블: {len(table_config_list)}개")
    return table_config_list


@task(
    retries=retry_count,
    retry_delay=timedelta(seconds=retry_delay_seconds),
    map_index_template=map_label_template,
)
def get_metadata_task(table_config: dict, data_interval_end=None):
    table_id = table_config["table_id"]
    _set_map_label(f"table_{table_id}")

    query = f"""select db_name, table_name, save_path, partitions, domain
    from table_meta where table_id = {table_id}"""

    results = postgres_query(pg_conn_id, query, fetch_result=True)

    if not results:
        raise AirflowFailException(f"table_meta에 table_id={table_id} 정보가 없습니다.")

    row = results[0]
    db_name = row[0].lower()
    table_name = row[1].lower()
    save_path = row[2]
    partition_cols = [p.strip() for p in row[3].split(",")]
    domain = row[4]

    domain_path = DOMAIN_PATH_MAP.get(domain)
    if not domain_path:
        raise AirflowFailException(f"not support domain: {domain}")

    save_full_path = f"{domain_path}{save_path}/{table_name}"
    temp_full_path = f"{merge_workspace_path}/temp/{table_name}"
    backup_full_path = f"{merge_workspace_path}/backup/{table_name}"

    run_date = data_interval_end.in_timezone("Asia/Seoul")
    months_ago = table_config.get("months_ago")
    if months_ago is None:
        raise AirflowFailException(f"table_config에 'months_ago' 키가 없습니다. (table_id={table_id})")
    target_month = run_date.subtract(months=months_ago)

    start_date = target_month.start_of("month").to_date_string()
    end_date = target_month.end_of("month").to_date_string()

    metadata = {
        "table_id": table_id,
        "db_name": db_name,
        "table_name": table_name,
        "partition_cols": partition_cols,  # 최대 2개, 첫번째는 항상 날짜 컬럼
        "save_path": save_full_path,
        "temp_path": temp_full_path,
        "backup_path": backup_full_path,
        "start_date": start_date,
        "end_date": end_date,
        "sort_columns": table_config.get("sort_columns"),
        "compression": table_config.get("compression", "snappy"),
        "skip_timestamp_shift": table_config.get("skip_timestamp_shift") is True,
    }

    log.info(f"작업에 사용될 metadata: {metadata}")

    return metadata


@task(
    retries=retry_count,
    retry_delay=timedelta(seconds=retry_delay_seconds),
    map_index_template=map_label_template,
)
def impala_health_check_task(metadata, refresh_flags):
    _set_map_label(metadata["table_name"])

    db_name = metadata["db_name"]
    table_name = metadata["table_name"]

    query = f"show tables in {db_name} like '{table_name}_t'"

    passed_clusters = []
    conn_failed_clusters = []
    missing_table_clusters = []

    for cluster, is_active in refresh_flags.items():
        if not is_active:
            continue
        result_df = impala_query(query, cluster, True)
        if result_df is None:
            conn_failed_clusters.append(cluster)
        elif result_df.empty:
            missing_table_clusters.append(cluster)
        else:
            passed_clusters.append(cluster)

    # 테이블 없음: 다시 시도해도 결과가 같으므로 즉시 실패
    if missing_table_clusters:
        raise AirflowFailException(f"{db_name}.{table_name}_t 테이블 없음: {missing_table_clusters}")

    # 연결 실패: 일시적 장애일 수 있으므로 retry
    if conn_failed_clusters:
        raise AirflowException(f"impala 연결 실패 (retry 대상): {conn_failed_clusters}")

    if not passed_clusters:
        raise AirflowFailException("active 클러스터가 없습니다. refresh_flags Variable을 확인하세요.")

    log.info(f"health check 통과 클러스터: {passed_clusters}")
    return passed_clusters


@task(
    retries=retry_count,
    retry_delay=timedelta(seconds=retry_delay_seconds),
    map_index_template=map_label_template,
)
def log_before_count_task(metadata, cluster_list):
    _set_map_label(metadata["table_name"])

    table_id = metadata["table_id"]
    db_name = metadata["db_name"]
    table_name = metadata["table_name"]
    part1_column = metadata["partition_cols"][0]
    start_date = metadata["start_date"]
    end_date = metadata["end_date"]

    count_cluster = base_impala_cluster if base_impala_cluster in cluster_list else cluster_list[0]
    log.info(f"before count 조회 클러스터: {count_cluster}")

    count_query = f"""
        select {part1_column}, count(*)
        from {db_name}.{table_name}_t
        where {part1_column} between '{start_date}' and '{end_date}'
        group by {part1_column}
    """
    result_df = impala_query(count_query, count_cluster, True)

    # None: Impala 연결 실패 또는 쿼리 실행 오류 → 일시적 장애일 수 있으므로 retry
    if result_df is None:
        raise AirflowException(
            f"Impala 연결 오류로 count 조회 실패:[{count_cluster}] {db_name}.{table_name}_t / {start_date} ~ {end_date}"
        )

    if result_df.empty:
        raise AirflowSkipException(
            f"대상 월 데이터 없음. 병합 대상 없으므로 skip 처리: "
            f"{db_name}.{table_name}_t / {start_date} ~ {end_date}"
        )

    value_list = [
        f"('{table_id}', {count}, 0, NOW(), NOW(), '{target_date}')"
        for target_date, count in result_df.itertuples(index=False)
    ]
    value_block = ",".join(value_list)

    insert_query = f"""
        insert into merge_log (table_id, before_count, after_count, create_time, update_time, target_date)
        values {value_block}
        on conflict (table_id, target_date)
        do update set before_count = excluded.before_count, update_time = now();
    """
    try:
        postgres_query(pg_conn_id, insert_query, commit=True)
    except Exception as e:
        raise AirflowException(
            f"merge_log before_count 기록 실패 (table_id={table_id}, {start_date} ~ {end_date}): {e}"
        )

    log.info(f"merge_log before_count 기록 완료 | table_id: {table_id} | {start_date} ~ {end_date} | {len(value_list)}일")


@task(
    retries=retry_count,
    retry_delay=timedelta(seconds=retry_delay_seconds),
    max_active_tis_per_dagrun=livy_max_active,
    map_index_template=map_label_template,
)
def livy_task(metadata):
    _set_map_label(metadata["table_name"])

    table_name = metadata["table_name"]
    sort_columns = metadata.get("sort_columns")
    job_execution_time = pendulum.now("Asia/Seoul").strftime("%Y%m%d_%H%M%S")
    batch_name = f"Small-file-merge-monthly-{table_name}_{job_execution_time}"
    spark_args = [
        "--save-path", metadata["save_path"],
        "--temp-path", metadata["temp_path"],
        "--start-date", metadata["start_date"],
        "--end-date", metadata["end_date"],
        "--partition-cols", ",".join(metadata["partition_cols"]),
        "--compression", metadata["compression"]
    ]

    if sort_columns:
        spark_args.extend(["--sort-columns", sort_columns])

    if metadata["skip_timestamp_shift"]:
        spark_args.append("--skip-timestamp-shift")

    log.info(f"Livy 배치 제출 시작 | batch_name: {batch_name} | args: {spark_args}")

    livy_status = create_livy_batch(
        name=batch_name,
        file=merge_pyspark_script,
        cluster=livy_cluster,
        args=spark_args,
        driver_memory="10G",
        driver_cores=4,
        executor_memory="10G",
        executor_cores=5,
        num_executors=10,
        queue=livy_queue,
        spark_conf={
            "spark.sql.parquet.int96RebaseModeInRead": "LEGACY",
            "spark.sql.parquet.int96RebaseModeInWrite": "LEGACY",
            "spark.sql.adaptive.enabled": "true",
            "spark.sql.adaptive.advisoryPartitionSizeInBytes": "6G"
        }
    )

    # 제출 실패/RUNNING 미도달 시 wrapper가 배치를 kill하므로 재제출해도 안전 → retry
    # 제출 이후 단계의 실패는 Spark가 이미 실행 중일 수 있어 retry하지 않는다 (같은 temp 경로 중복 쓰기 방지)
    if not livy_status:
        raise AirflowException(f"Livy 배치 제출 실패 또는 RUNNING 상태 미달: {batch_name}")

    # Livy 서버에 배치가 등록되기까지 약간의 지연이 있어 대기 후 조회
    time.sleep(livy_register_wait_seconds)
    try:
        (livy_batch_id, livy_state) = get_livy_batch_id_by_name(batch_name, livy_cluster)
    except Exception as e:
        raise AirflowFailException(f"Livy API 오류로 batch ID 조회 실패: {batch_name}: {e}")

    # get_livy_batch_id_by_name은 배치를 찾지 못하면 (-1, None)을 반환한다.
    if livy_batch_id == -1:
        raise AirflowFailException(f"Livy batch를 찾을 수 없습니다: {batch_name}")

    log.info(f"livy batch id: {livy_batch_id}, initial state: {livy_state}")

    # get_livy_batch_by_id는 API 오류 시 None을 반환한다.
    livy_batch_obj = get_livy_batch_by_id(livy_batch_id, livy_cluster)
    if livy_batch_obj is None:
        raise AirflowFailException(f"Livy batch 객체 조회 실패 (id={livy_batch_id})")

    livy_batch_obj.wait()
    final_state = livy_batch_obj.state
    log.info(f"livy batch final state: {final_state}")

    if final_state != SessionState.SUCCESS:
        raise AirflowFailException(f"livy batch failed with state: {final_state}")


@task(
    retries=retry_count,
    retry_delay=timedelta(seconds=retry_delay_seconds),
    map_index_template=map_label_template,
)
def compare_file_stats_task(metadata):
    _set_map_label(metadata["table_name"])

    save_path = metadata["save_path"]
    temp_path = metadata["temp_path"]
    part1_column = metadata["partition_cols"][0]
    ym = metadata["start_date"][:7]

    # 경로의 '{part1_column}=' 뒤 날짜값을 key로 사용
    def _stats_by_date(path):
        return {p.split(f"{part1_column}=")[-1]: v for p, v in _hdfs_count(path).items()}

    before_stats = _stats_by_date(f"{save_path}/{part1_column}={ym}-*")
    after_stats = _stats_by_date(f"{temp_path}/{part1_column}={ym}-*")

    def size_format(size_bytes: int):
        for unit in ["B", "KB", "MB", "GB"]:
            if size_bytes < 1024:
                return f"{size_bytes:.2f} {unit}"
            size_bytes /= 1024
        return f"{size_bytes:.2f} TB"

    target_dates = sorted(before_stats.keys())
    total_before_cnt = total_after_cnt = 0
    total_before_size = total_after_size = 0

    lines = [
        "",
        f"[ Merge 전후 파일 비교 ] {metadata['db_name']}.{metadata['table_name']}",
        "partition | before count | after count | before size | after size",
    ]

    for date_val in target_dates:
        before = before_stats.get(date_val)
        after = after_stats.get(date_val)
        if not after:
            log.warning(f"{part1_column}={date_val}: after 통계 없음, 비교에서 제외")
            continue
        total_before_cnt += before["file_cnt"]
        total_after_cnt += after["file_cnt"]
        total_before_size += before["size_bytes"]
        total_after_size += after["size_bytes"]
        lines.append(
            f"{part1_column}={date_val} | {before['file_cnt']:,} | {after['file_cnt']:,} | "
            f"{size_format(before['size_bytes'])} | {size_format(after['size_bytes'])}"
        )

    if total_before_cnt == 0 or total_before_size == 0:
        log.warning(f"파일 통계가 없어 비교를 건너뜁니다: {metadata['db_name']}.{metadata['table_name']}")
        return

    cnt_rate = (1 - total_after_cnt / total_before_cnt) * 100
    size_rate = (1 - total_after_size / total_before_size) * 100

    lines += [
        f"TOTAL | {total_before_cnt:,} | {total_after_cnt:,} | "
        f"{size_format(total_before_size)} | {size_format(total_after_size)}",
        f"파일 감소율: {cnt_rate:.1f}% | 사이즈 감소율: {size_rate:.1f}%",
    ]

    log.info("\n".join(lines))


@task(
    retries=retry_count,
    retry_delay=timedelta(seconds=retry_delay_seconds),
    map_index_template=map_label_template,
)
def get_partitions_task(metadata, cluster_list):
    _set_map_label(metadata["table_name"])

    part1_column = metadata["partition_cols"][0]
    manifest_path = f"{metadata['temp_path']}/manifest/*.json"

    try:
        manifest_json = _hdfs("-cat", manifest_path, check=True)
    except subprocess.CalledProcessError as e:
        raise AirflowException(f"manifest HDFS 읽기 실패 (retry 대상): {e.stderr}")
    except Exception as e:
        raise AirflowException(f"manifest 읽기 실패 (retry 대상): {e}")

    try:
        partition_list = [json.loads(line) for line in manifest_json.stdout.splitlines() if line.strip()]
    except Exception as e:
        raise AirflowFailException(f"manifest JSON 파싱 실패: {e}")

    if not partition_list:
        raise AirflowFailException(f"manifest가 비어있습니다. Spark 작업 결과를 확인하세요: {manifest_path}")

    groups = defaultdict(list)
    for p in partition_list:
        groups[str(p[part1_column])].append(p)

    date_groups = [
        {
            "cluster_list": cluster_list,
            "metadata": metadata,
            "target_date": target_date,
            "partitions": partitions,
        }
        for target_date, partitions in groups.items()
    ]

    log.info(f"manifest 파티션 {len(partition_list)}개 → {len(date_groups)}개 날짜 그룹으로 로드 완료")

    return date_groups


@task(retries=retry_count, retry_delay=timedelta(seconds=retry_delay_seconds), trigger_rule="none_failed")
def collect_swap_targets_task(date_groups_by_table):
    """모든 테이블의 병합이 성공하면 날짜 목록을 하나로 합친다. 하나라도 실패하면 실행되지 않고, skip된 테이블은 제외한다."""
    # skip된 테이블의 자리에는 None이나 Airflow 내부 객체가 들어오므로 list만 사용한다.
    swap_targets = [
        date_group
        for date_groups in date_groups_by_table if isinstance(date_groups, list)
        for date_group in date_groups
    ]
    log.info(f"swap/refresh 대상: {len(swap_targets)}개 날짜")
    return swap_targets


@task(
    max_active_tis_per_dagrun=swap_max_active,
    map_index_template=map_label_template,
)
def swap_refresh_task(cluster_list, metadata, target_date, partitions):
    _set_map_label(f"{metadata['table_name']} {target_date}")

    base_path = metadata["save_path"]
    temp_path = metadata["temp_path"]
    backup_path = metadata["backup_path"]
    db_name = metadata["db_name"]
    table_id = metadata["table_id"]
    table_name = metadata["table_name"]
    part1_column = metadata["partition_cols"][0]

    if not partitions:
        raise AirflowFailException(
            f"manifest에 target_date={target_date}에 해당하는 파티션이 없습니다."
            f"Livy 결과를 확인하세요: {table_name}"
        )

    temp_target_path = f"{temp_path}/{part1_column}={target_date}"
    base_target_path = f"{base_path}/{part1_column}={target_date}"
    backup_target_path = f"{backup_path}/{part1_column}={target_date}"

    # retry 시 swap이 이미 완료된 경우 refresh 단계로 바로 진행
    # -test는 경로가 없을 때와 HDFS 오류를 구분할 수 없어 -ls의 오류 메시지로 판단한다.
    temp_check = _hdfs("-ls", "-d", temp_target_path)
    temp_exists = temp_check.returncode == 0
    if not temp_exists and "No such file or directory" not in temp_check.stderr:
        raise AirflowFailException(f"temp 경로 확인 실패: {temp_target_path}: {temp_check.stderr}")

    if not temp_exists:
        log.info("Data Swap 이미 완료. Refresh로 넘어갑니다.")
    else:
        try:
            _hdfs("-mkdir", "-p", backup_path, check=True)
        except subprocess.CalledProcessError as e:
            raise AirflowFailException(f"backup 디렉토리 생성 실패: {e.stderr}")

        try:
            _hdfs("-mv", base_target_path, backup_path, check=True)
        except subprocess.CalledProcessError as e:
            log.warning(
                f"이전 실행이 swap 도중 중단되어 base에 {target_date} 데이터가 없고 backup에만 있다면, "
                f"아래 명령어로 복구한 뒤 이 태스크를 Clear하세요:\n"
                f"  hdfs dfs -mv {backup_target_path} {base_path}"
            )
            raise AirflowFailException(f"base→backup 이동 실패: {e.stderr}")

        try:
            _hdfs("-mv", temp_target_path, base_path, check=True)
        except subprocess.CalledProcessError as e:
            log.error(f"temp→base 이동 실패, 롤백 시도: {e.stderr}")
            try:
                _hdfs("-mv", backup_target_path, base_path, check=True)
                log.info(f"롤백 완료: {backup_target_path} -> {base_path}")
            except subprocess.CalledProcessError as rollback_e:
                log.warning(
                    f"롤백 실패 - 수동 복구 필요. 아래 명령어를 순서대로 실행하세요:\n"
                    f"  1. hdfs dfs -mv {backup_target_path} {base_path}\n"
                    f"롤백 실패 원인: {rollback_e.stderr}"
                )
            raise AirflowFailException(f"HDFS swap 실패: {e.stderr}")

        log.info(f"hdfs swap complete: {base_target_path} -> {backup_path}, {temp_target_path} -> {base_path}")

    def _prepare_sessions(cluster_list: list):
        prepared = {}
        for cluster in cluster_list:
            hook = HttpHook(method="GET", http_conn_id=f"http_{cluster}_impala")
            session = hook.get_conn()
            prepared[cluster] = (hook, session)
        return prepared

    def _refresh_partition(cluster: str, hook: HttpHook, session: Session):
        end_point = "/api/partition/refresh"
        url = hook.url_from_endpoint(end_point)
        failed_partitions = []
        for partition_dict in partitions:
            partition_spec = _partition_spec(partition_dict)
            params = {"dbName": db_name, "tableName": f"{table_name}_t", "partitionName": partition_spec}

            for attempt in range(1, refresh_api_retries + 1):
                try:
                    response = session.get(url, params=params, timeout=refresh_api_timeout_seconds)
                    response.raise_for_status()
                    break
                except Exception as api_e:
                    log.warning(
                        f"[{cluster}][API] partition refresh attempt {attempt}/{refresh_api_retries} failed: {api_e}"
                    )
                    if attempt < refresh_api_retries:
                        time.sleep(refresh_api_retry_sleep_seconds)
            else:
                log.warning(f"[{cluster}] API {refresh_api_retries}회 실패 -> fallback 대상")
                failed_partitions.append(partition_spec)

        return failed_partitions

    def _fallback_refresh(cluster: str, failed_partitions: list):
        for partition_spec in failed_partitions:
            try:
                impala_query(f"refresh {db_name}.{table_name}_t partition ({partition_spec})", cluster)
                log.info(f"[{cluster}] partition refresh success: {partition_spec}")
            except Exception as fallback_e:
                log.error(f"[{cluster}] fallback Refresh 실패: {partition_spec}. {fallback_e}")
                return False
        return True

    def _count(cluster: str):
        count_query = f"select count(*) from {db_name}.{table_name}_t where {part1_column} = '{target_date}'"
        for attempt in range(1, count_retries + 1):
            try:
                result_df = impala_query(count_query, cluster, True)
                count = int(result_df.iloc[0, 0])
                return count
            except Exception as count_e:
                log.warning(f"[{cluster}] count query attempt {attempt}/{count_retries} failed: {count_e}")
                if attempt < count_retries:
                    time.sleep(count_retry_sleep_seconds)
                else:
                    log.error(f"[{cluster}] {target_date} 모든 Count 시도가 실패했습니다.")
        return None

    prepared = _prepare_sessions(cluster_list)

    failed_clusters = []
    failed_partitions_map = {}

    try:
        with ThreadPoolExecutor(max_workers=len(cluster_list)) as executor:
            future_map = {
                executor.submit(_refresh_partition, cluster, *prepared[cluster]): cluster for cluster in cluster_list
            }
            for future in as_completed(future_map):
                cluster = future_map[future]
                try:
                    failed_partitions_map[cluster] = future.result()
                except Exception as e:
                    log.error(f"[{cluster}] API Refresh 예외 발생: {e}")
                    log.error(f"[{cluster}] 전체 Partition을 Impala Connection으로 시도 합니다.")
                    failed_partitions_map[cluster] = [
                        _partition_spec(partition_dict) for partition_dict in partitions
                    ]
    finally:
        for _, session in prepared.values():
            session.close()

    # API 실패 클러스터만 메인 스레드에서 순차 Fallback
    for cluster in cluster_list:
        failed_partitions = failed_partitions_map.get(cluster)
        if failed_partitions and not _fallback_refresh(cluster, failed_partitions):
            failed_clusters.append(cluster)

    if failed_clusters:
        raise AirflowFailException(f"다음 클러스터 refresh 실패: {failed_clusters}")

    cluster_count_dict = {}
    count_failed = []
    for cluster in cluster_list:
        count = _count(cluster)
        if count is None:
            count_failed.append(cluster)
        else:
            cluster_count_dict[cluster] = count

    if count_failed:
        raise AirflowFailException(f"Count 실패 클러스터: {count_failed}")

    count_list = list(cluster_count_dict.values())
    main_count = count_list[0]

    if not all(count == main_count for count in count_list):
        raise AirflowException(f"클러스터간 count 불일치: {cluster_count_dict}")

    update_query = f"""
            update merge_log set after_count = {main_count}, update_time = now()
            where table_id = '{table_id}' and target_date = '{target_date}'
            """
    try:
        postgres_query(pg_conn_id, update_query, commit=True)
    except Exception as e:
        raise AirflowFailException(
            f"merge_log after_count 업데이트 실패 (table_id={table_id}, target_date={target_date}): {e}"
        )

    log.info(
        f"merge_log after_count 업데이트 완료 | table_id: {table_id} | "
        f"target_date: {target_date} | after_count: {main_count}"
    )


@task_group
def table_group(table_config, refresh_flags):
    metadata = get_metadata_task(table_config)
    cluster_list = impala_health_check_task(metadata, refresh_flags)
    log_before = log_before_count_task(metadata, cluster_list)
    livy_job = livy_task(metadata)
    compare_file_stats = compare_file_stats_task(metadata)
    date_groups = get_partitions_task(metadata, cluster_list)

    cluster_list >> log_before >> livy_job >> compare_file_stats >> date_groups

    return date_groups


def create_monthly_parallel_dag(dag_id, config_variable, schedule):
    @dag(
        dag_id=dag_id,
        schedule=schedule,
        start_date=pendulum.datetime(2026, 4, 14, tz="Asia/Seoul"),
        catchup=False,
        default_args={
            "depends_on_past": False,
            "weight_rule": WeightRule.UPSTREAM,
            "on_failure_callback": dag_failure_alarm,
        },
        max_active_runs=1,
        max_active_tasks=20,
        tags=["monthly", "parallel", "livy", "merge"]
    )
    def monthly_parallel_merge_dag():
        refresh_flags_dict = load_refresh_flags_task()
        table_config_list = load_table_config_task(config_variable)

        # 1단계: 테이블별 병합. 그룹을 매핑해야 모든 테이블이 같은 task_id를 써서 Livy 제한이 전체에 적용된다.
        date_groups = table_group.partial(refresh_flags=refresh_flags_dict).expand(table_config=table_config_list)

        # 2단계: 모든 테이블의 병합이 성공하면 (테이블, 날짜)마다 태스크 1개로 swap/refresh
        swap_refresh_task.expand_kwargs(collect_swap_targets_task(date_groups))

    return monthly_parallel_merge_dag()


# Small-File-Merge-Monthly와 Variable, temp/backup 경로를 공유하므로 두 DAG를 동시에 실행하지 않는다.
create_monthly_parallel_dag("Small-File-Merge-Monthly-Parallel", "monthly_merge_table_config", None)
