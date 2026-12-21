import json, logging, pendulum, time, subprocess
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import timedelta
from typing import Dict, List
from requests import Session

from airflow.sdk import dag, task, task_group, WeightRule, Variable
from airflow.providers.http.hooks.http import HttpHook
from airflow.exceptions import AirflowFailException, AirflowException, AirflowSkipException
from livy import SessionState

from common.postgres_wrapper import postgres_query
from common.impyla_wrapper import impala_query
from common.livy_wrapper import create_livy_batch, get_livy_batch_id_by_name, get_livy_batch_by_id
from common.alarm_wrapper import send_alarm

log = logging.getLogger(__name__)

def dag_failure_alarm(context):
    dag_id = context['dag'].dag_id
    message = f"{dag_id} 작업에 실패하였습니다."
    send_alarm(context, message=message)


pg_conn_id = "postgres_db"
base_impala_cluster = "cluster1"
livy_cluster = "cluster2"
livy_queue = "impalaetl"
impala_refresh_variable = "impala_refresh_flags"
merge_pyspark_script = "hdfs://path1.com/impala/merge/script_small_files_merge.py"
merge_workspace_path = "hdfs://path1.com/impala/merge"


# 도메인별 HDFS base URL. 도메인 추가 시 여기에만 추가하면 된다.
DOMAIN_PATH_MAP = {
    "path1": "hdfs://path1.com/impala",
    "path2": "hdfs://path2.com/impala",
    "path3": "hdfs://path3.com/impala"
}

retry_count = 3
retry_delay_seconds = 60

# swap_refresh_task / livy_task 내부 재시도 설정
refresh_api_retries = 3              # partition refresh API 파티션당 시도 횟수
refresh_api_retry_sleep_seconds = 5  # refresh API 재시도 간격
refresh_api_timeout_seconds = 60     # refresh API 요청 timeout
count_retries = 3                    # 클러스터별 after count 시도 횟수
count_retry_sleep_seconds = 30       # after count 재시도 간격
livy_register_wait_seconds = 5       # Livy 배치 등록 지연 대기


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

    result = {item['cluster']: item['flag'] for item in refresh_flags}
    
    active = [cluster for cluster, flag in result.items() if flag]
    inactive = [cluster for cluster, flag in result.items() if not flag]
    log.info(f"refresh 대상 클러스터: {active}")
    
    if inactive:
        log.info(f"refresh 비활성 클러스터 (skip): {inactive}")

    return result

@task(retries=retry_count, retry_delay=timedelta(seconds=retry_delay_seconds))
def get_metadata_task(table_config: Dict, data_interval_end=None):
    """
    Postgres table_meta에서 메타정보를 조회하고, months_ago 기반으로 병합 대상 월의
    시작일/종료일을 계산하여 반환한다.

    daily와의 차이점:
        - days_ago 대신 months_ago를 사용한다.
        - target_date 단일값 대신 start_date, end_date를 반환한다.

    Args:
        table_config (dict): Airflow Variable의 테이블 설정 항목 1개.
                             months_ago 기준으로 대상 월을 계산한다.
        data_interval_end: Airflow context에서 자동 주입되는 실행 기준 시각.

    Returns:
        dict: start_date, end_date 등 월별 태스크 공통 메타정보.
    """
    table_id = table_config['table_id']

    query = f"""select db_name, table_name, save_path, partitions, domain
    from table_meta where table_id = {table_id}"""

    results = postgres_query(pg_conn_id, query, fetch_result=True)

    if not results:
        raise AirflowFailException(f"table_meta에 table_id={table_id} 정보가 없습니다.")

    row = results[0]
    db_name = row[0].lower()
    table_name = row[1].lower()
    save_path = row[2]
    partition_cols = [p.strip() for p in row[3].split(',')]
    domain = row[4]

    domain_path = DOMAIN_PATH_MAP.get(domain)
    if not domain_path:
        raise AirflowFailException(f'not support domain: {domain}')

    save_full_path = f"{domain_path}{save_path}/{table_name}"
    temp_full_path = f"{merge_workspace_path}/temp/{table_name}"
    backup_full_path = f"{merge_workspace_path}/backup/{table_name}"

    # data_interval_end 기준으로 KST 변환 후 months_ago만큼 빼서 대상 월 계산
    run_date = data_interval_end.in_timezone('Asia/Seoul')
    months_ago = table_config.get('months_ago')
    if months_ago is None:
        raise AirflowFailException(f"table_config에 'months_ago' 키가 없습니다. (table_id={table_id})")
    target_month = run_date.subtract(months=months_ago)
    
    start_date = target_month.start_of('month').to_date_string()   # 예: "2024-01-01"
    end_date = target_month.end_of('month').to_date_string()       # 예: "2024-01-31"

    metadata = {
        'table_id': table_id,
        'db_name': db_name,
        'table_name': table_name,
        'partition_cols': partition_cols,   # 최대 2개, 첫번째는 항상 날짜 컬럼
        'save_path': save_full_path,
        'temp_path': temp_full_path,
        'backup_path': backup_full_path,
        'start_date': start_date,
        'end_date': end_date,
        'sort_columns': table_config.get('sort_columns'),
        'compression': table_config.get('compression', 'snappy'),
    }

    log.info(f"작업에 사용될 metadata: {metadata}")

    return metadata


@task(retries=retry_count, retry_delay=timedelta(seconds=retry_delay_seconds))
def impala_health_check_task(metadata, refresh_flags):
    db_name = metadata['db_name']
    table_name = metadata['table_name']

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


@task(retries=retry_count, retry_delay=timedelta(seconds=retry_delay_seconds))
def log_before_count_task(metadata, cluster_list):
    table_id = metadata['table_id']
    db_name = metadata['db_name']
    table_name = metadata['table_name']
    part1_column = metadata['partition_cols'][0]
    start_date = metadata['start_date']
    end_date = metadata['end_date']

    # health check를 통과한(flag=true) 클러스터 중에서 count 조회 클러스터를 고른다.
    # base_impala_cluster가 포함되어 있으면 우선 사용하고, 없으면 첫번째 클러스터를 사용한다.
    count_cluster = base_impala_cluster if base_impala_cluster in cluster_list else cluster_list[0]
    log.info(f"before count 조회 클러스터: {count_cluster}")

    # 대상 월 전체를 날짜별로 GROUP BY하여 한 번에 조회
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

    # empty: GROUP BY 결과가 없음 = 해당 월에 데이터 자체가 없음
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


@task(retries=retry_count, retry_delay=timedelta(seconds=retry_delay_seconds))
def livy_task(metadata):
    table_name = metadata['table_name']
    sort_columns = metadata.get('sort_columns')
    job_execution_time = pendulum.now('Asia/Seoul').strftime('%Y%m%d_%H%M%S')
    batch_name = f"Small-file-merge-monthly-{table_name}_{job_execution_time}"
    spark_args = [
        "--save-path", metadata['save_path'],
        "--temp-path", metadata['temp_path'],
        "--start-date", metadata['start_date'],
        "--end-date", metadata['end_date'],
        "--partition-cols", ','.join(metadata['partition_cols']),
        "--compression", metadata['compression']
    ]

    if sort_columns:
        spark_args.extend(['--sort-columns', sort_columns])

    log.info(f"Livy 배치 제출 시작 | batch_name: {batch_name} | args: {spark_args}")

    livy_status = create_livy_batch(
        name=batch_name,
        file=merge_pyspark_script,
        cluster=livy_cluster,
        args=spark_args,
        driver_memory='10G',
        driver_cores=4,
        executor_memory='10G',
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


@task(retries=retry_count, retry_delay=timedelta(seconds=retry_delay_seconds))
def compare_file_stats_task(metadata):
    save_path = metadata['save_path']
    temp_path = metadata['temp_path']
    part1_column = metadata['partition_cols'][0]
    ym = metadata['start_date'][:7]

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
            f"{part1_column}={date_val} | {before['file_cnt']:,} | {after['file_cnt']:,} | {size_format(before['size_bytes'])} | {size_format(after['size_bytes'])}"
        )
    
    if total_before_cnt == 0 or total_before_size == 0:
        log.warning(f"파일 통계가 없어 비교를 건너뜁니다: {metadata['db_name']}.{metadata['table_name']}")
        return

    cnt_rate = (1 - total_after_cnt / total_before_cnt) * 100
    size_rate = (1 - total_after_size / total_before_size) * 100

    lines += [
        f"TOTAL | {total_before_cnt:,} | {total_after_cnt:,} | {size_format(total_before_size)} | {size_format(total_after_size)}",
        f"파일 감소율: {cnt_rate:.1f}% | 사이즈 감소율: {size_rate:.1f}%",
    ]
        
    log.info("\n".join(lines))


@task(retries=retry_count, retry_delay=timedelta(seconds=retry_delay_seconds))
def get_partitions_task(metadata):
    part1_column = metadata['partition_cols'][0]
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
        {"target_date": target_date, "partitions": partitions}
        for target_date, partitions in groups.items()
    ]

    log.info(f"manifest 파티션 {len(partition_list)}개 → {len(date_groups)}개 날짜 그룹으로 로드 완료")

    return date_groups


@task
def swap_refresh_task(cluster_list, metadata, target_date, partitions):
    base_path = metadata['save_path']
    temp_path = metadata['temp_path']
    backup_path = metadata['backup_path']
    db_name = metadata['db_name']
    table_id = metadata['table_id']
    table_name = metadata['table_name']
    part1_column = metadata['partition_cols'][0]

    if not partitions:
        raise AirflowFailException(
            f"manifest에 target_date={target_date}에 해당하는 파티션이 없습니다."
            f"Livy 결과를 확인하세요: {table_name}"
        )

    temp_target_path = f"{temp_path}/{part1_column}={target_date}"
    base_target_path = f"{base_path}/{part1_column}={target_date}"
    backup_target_path = f"{backup_path}/{part1_column}={target_date}"

    # retry 시 swap이 이미 완료된 경우 refresh 단계로 바로 진행
    temp_exists = _hdfs("-test", "-e", temp_target_path).returncode == 0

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


    def _prepare_sessions(cluster_list: List):
        prepared = {}
        for cluster in cluster_list:
            hook = HttpHook(method='GET', http_conn_id=f'http_{cluster}_impala')
            session = hook.get_conn()
            prepared[cluster] = (hook, session)
        return prepared


    def _refresh_partition(cluster:str, hook:HttpHook, session:Session):
        end_point = '/api/partition/refresh'
        url = hook.url_from_endpoint(end_point)
        failed_partitions = []
        for partition_dict in partitions:
            partition_spec = _partition_spec(partition_dict)
            params={"dbName": db_name, "tableName": f'{table_name}_t', "partitionName": partition_spec}

            for attempt in range(1, refresh_api_retries + 1):
                try:
                    response = session.get(url, params=params, timeout=refresh_api_timeout_seconds)
                    response.raise_for_status()
                    break
                except Exception as api_e:
                    log.warning(f"[{cluster}][API] partition refresh attempt {attempt}/{refresh_api_retries} failed: {api_e}")
                    if attempt < refresh_api_retries:
                        time.sleep(refresh_api_retry_sleep_seconds)
            else:
                log.warning(f"[{cluster}] API {refresh_api_retries}회 실패 -> fallback 대상")
                failed_partitions.append(partition_spec)
        
        return failed_partitions


    def _fallback_refresh(cluster:str, failed_partitions:list):
        for partition_spec in failed_partitions:
            try:
                impala_query(f"refresh {db_name}.{table_name}_t partition ({partition_spec})", cluster)
                log.info(f"[{cluster}] partition refresh success: {partition_spec}")
            except Exception as fallback_e:
                log.error(f"[{cluster}] fallback Refresh 실패: {partition_spec}. {fallback_e}")
                return False
        return True

    
    def _count(cluster:str):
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

    # 준비: 클러스터별 Session 생성
    prepared = _prepare_sessions(cluster_list)

    failed_clusters = []
    failed_partitions_map = {}

    # 1단계: API로 병렬 Refresh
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
                    failed_partitions_map[cluster] = [_partition_spec(partition_dict) for partition_dict in partitions]
    finally:
        for _, session in prepared.values():
            session.close()

    # 2단계: API 실패 클러스터만 메인 스레드에서 순차 Fallback
    for cluster in cluster_list:
        failed_partitions = failed_partitions_map.get(cluster)
        if failed_partitions and not _fallback_refresh(cluster, failed_partitions):
            failed_clusters.append(cluster)

    if failed_clusters:
        raise AirflowFailException(f"다음 클러스터 refresh 실패: {failed_clusters}")

    # 3단계: count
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

    # 4단계: count 검증 후 merge_log 업데이트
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
        raise AirflowFailException(f"merge_log after_count 업데이트 실패 (table_id={table_id}, target_date={target_date}): {e}")

    log.info(f"merge_log after_count 업데이트 완료 | table_id: {table_id} | target_date: {target_date} | after_count: {main_count}")


@task_group
def table_group(table_config, refresh_flags):
    metadata = get_metadata_task(table_config)
    cluster_list = impala_health_check_task(metadata, refresh_flags)
    log_before = log_before_count_task(metadata, cluster_list)
    livy_job = livy_task(metadata)
    compare_file_stats = compare_file_stats_task(metadata)
    date_groups = get_partitions_task(metadata)

    # swap_refresh_task는 date_groups의 날짜 수만큼 동적으로 병렬 확장된다.
    # date_groups: [{"target_date": "2025-01-01", "partitions": [...]}, ...]
    swap_refresh = swap_refresh_task.partial(
        cluster_list=cluster_list,
        metadata=metadata,
    ).expand_kwargs(date_groups)

    cluster_list >> log_before >> livy_job >> compare_file_stats >> date_groups >> swap_refresh


def create_monthly_dag(dag_id, config_variable, schedule):
    """
    월별 병합 DAG를 생성하는 팩토리 함수.

    Args:
        dag_id (str): Airflow DAG ID. 예: 'Small-File-Merge-Monthly'
        config_variable (str): 테이블 설정을 담은 Airflow Variable 이름.
                               예: 'monthly_merge_table_config'
        schedule (str or None): cron 표현식. None이면 수동 트리거 전용 DAG가 된다.

    Returns:
        DAG 인스턴스 (Airflow가 전역 스코프에서 자동 인식)

    Variable 형식 예시:
        [
            {"table_id": 1, "months_ago": 1, "sort_columns": "col1,col2", "compression": "snappy"},
            {"table_id": 2, "months_ago": 1, "compression": "zstd"}
        ]
        트리거 시점(data_interval_end, KST) 기준 months_ago개월 전 한 달 전체를 병합한다.
    """
    @dag(
        dag_id=dag_id,
        schedule=schedule,
        start_date=pendulum.datetime(2026, 4, 14, tz='Asia/Seoul'),
        catchup=False,
        default_args={
            'depends_on_past': False,
            'weight_rule': WeightRule.UPSTREAM,
            'on_failure_callback': dag_failure_alarm,
        },
        max_active_runs=1,      # 동일 DAG 중복 실행 방지
        max_active_tasks=20,    # 동시 처리 테이블 수 제한
        tags=["monthly","livy","merge"]
    )
    def monthly_merge_dag():
        refresh_flags_dict = load_refresh_flags_task()
        table_config_list = Variable.get(config_variable, deserialize_json=True, default=[])

        # Variable이 비어있으면 태스크 없이 DAG만 생성됨 (정상 동작)
        for table_config in table_config_list:
            table_id = table_config['table_id']
            table_group.override(group_id=f"table_{table_id}")(table_config, refresh_flags_dict)

    return monthly_merge_dag()

# ─────────────────────────────────────────────────────────────────────────────
# DAG 목록
# 테이블이 많아 실행 시각을 분산할 경우 아래에 한 줄씩 추가한다.
# 동일 테이블이 여러 Variable에 중복 등록되지 않도록 운영 관리 필요.
# ─────────────────────────────────────────────────────────────────────────────
create_monthly_dag('Small-File-Merge-Monthly', 'monthly_merge_table_config', None)
