import json, logging, pendulum, time, subprocess
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import timedelta, datetime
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

    # data_interval_end 기준으로 KST 변환 후 days_ago만큼 빼서 target_date 계산
    run_date = data_interval_end.in_timezone('Asia/Seoul')
    days_ago = table_config.get('days_ago')
    
    if days_ago is None:
        raise AirflowFailException(f"table_config에 'days_ago' 키가 없습니다. (table_id={table_id})")
    
    target_date = run_date.subtract(days=days_ago).to_date_string()

    metadata = {
        'table_id': table_id,
        'db_name': db_name,
        'table_name': table_name,
        'partition_cols': partition_cols,   # 최대 2개, 첫번째는 항상 날짜 컬럼
        'save_path': save_full_path,
        'temp_path': temp_full_path,
        'backup_path': backup_full_path,
        'target_date': target_date,
        'sort_columns': table_config.get('sort_columns'),
        'compression': table_config.get('compression', 'snappy')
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
    target_date = metadata['target_date']
    cutoff_time = datetime.now().isoformat()

    # health check를 통과한(flag=true) 클러스터 중에서 count 조회 클러스터를 고른다.
    # base_impala_cluster가 포함되어 있으면 우선 사용하고, 없으면 첫번째 클러스터를 사용한다.
    count_cluster = base_impala_cluster if base_impala_cluster in cluster_list else cluster_list[0]
    log.info(f"before count 조회 클러스터: {count_cluster}")

    count_query = f"select count(*) from {db_name}.{table_name}_t where {part1_column} = '{target_date}'"
    result_df = impala_query(count_query, count_cluster, True)

    # None: Impala 연결 실패 또는 쿼리 실행 오류 → 일시적 장애일 수 있으므로 retry
    if result_df is None:
        raise AirflowException(
            f"Impala 연결 오류로 count 조회 실패:[{count_cluster}] {db_name}.{table_name}_t / {target_date}"
        )

    # empty: count(*) 는 항상 1행을 반환해야 하므로 비어있으면 비정상
    if result_df.empty:
        raise AirflowFailException(
            f"count 쿼리 결과가 비어있습니다:[{count_cluster}] {db_name}.{table_name}_t / {target_date}"
        )

    count = int(result_df.iloc[0, 0])

    # count == 0: 해당 날짜에 데이터 없음 → 병합 대상 없으므로 이후 태스크 skip
    if count == 0:
        raise AirflowSkipException(
            f"count = 0. 병합 대상 데이터 없음으로 skip 처리: {db_name}.{table_name}_t / {target_date}"
        )

    insert_query = f"""
        insert into merge_log (table_id, before_count, after_count, create_time, update_time, target_date)
        values('{table_id}',{count},0,now(),now(),'{target_date}') on conflict (table_id, target_date)
        do update set before_count = excluded.before_count, update_time = now();
        """

    try:
        postgres_query(pg_conn_id, insert_query, commit=True)
    except Exception as e:
        raise AirflowException(f"merge_log before_count 기록 실패 (table_id={table_id}, target_date={target_date}): {e}")

    log.info(f"merge_log before_count 기록 완료 | table_id: {table_id} | target_date: {target_date} | before_count: {count}")

    return cutoff_time


@task(retries=retry_count, retry_delay=timedelta(seconds=retry_delay_seconds))
def livy_task(metadata):
    table_name = metadata['table_name']
    sort_columns = metadata.get('sort_columns')
    job_execution_time = pendulum.now('Asia/Seoul').strftime('%Y%m%d_%H%M%S')
    batch_name = f"Small-file-merge-daily-{table_name}_{job_execution_time}"
    spark_args = [
        "--save-path", metadata['save_path'],
        "--temp-path", metadata['temp_path'],
        "--start-date", metadata['target_date'],
        "--end-date", metadata['target_date'],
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
def check_new_file_task(metadata, cutoff_time):
    base_path = metadata['save_path']
    part1_column = metadata['partition_cols'][0]
    target_date = metadata['target_date']

    base_target_path = f"{base_path}/{part1_column}={target_date}"

    cutoff = datetime.fromisoformat(cutoff_time) - timedelta(minutes=1)

    # -ls -d: 날짜 디렉토리 자신 (파티션이 날짜 하나뿐인 테이블은 파일이 이 디렉토리에 바로 쌓인다)
    # -ls -R: 하위 디렉토리 (2단 파티션)
    listing = []
    for ls_args in (["-ls", "-d"], ["-ls", "-R"]):
        result = _hdfs(*ls_args, base_target_path)
        if result.returncode != 0:
            raise AirflowException(f"source 경로 조회 실패 (retry 대상): {result.stderr}")
        listing.extend(result.stdout.splitlines())

    detected = None
    for line in listing:
        if not line.startswith("d"):
            continue
        parts = line.split()
        if len(parts) < 8:
            continue
        mtime = datetime.strptime(f"{parts[5]} {parts[6]}", "%Y-%m-%d %H:%M")
        if mtime > cutoff:
            detected = (parts[-1], mtime)
            break

    if detected:
        path, mtime = detected
        raise AirflowFailException(
            f"livy_task 실행 중 새 파일 유입 감지: {path} (mtime={mtime}). "
            f"count_before부터 재시작 필요."
        )

    log.info(f"신규 파일 유입 없음 확인: {base_target_path}")


@task(retries=retry_count, retry_delay=timedelta(seconds=retry_delay_seconds))
def compare_file_stats_task(metadata):
    save_path = metadata['save_path']
    temp_path = metadata['temp_path']
    part1_column = metadata['partition_cols'][0]
    target_date = metadata['target_date']

    # 단일 날짜 경로이므로 결과는 최대 1건
    before = next(iter(_hdfs_count(f"{save_path}/{part1_column}={target_date}").values()), None)
    after = next(iter(_hdfs_count(f"{temp_path}/{part1_column}={target_date}").values()), None)

    def size_format(size_bytes: int):
        for unit in ["B", "KB", "MB", "GB"]:
            if size_bytes < 1024:
                return f"{size_bytes:.2f} {unit}"
            size_bytes /= 1024
        return f"{size_bytes:.2f} TB"

    if not before or not after or before['file_cnt'] == 0 or before['size_bytes'] == 0:
        log.warning(f"파일 통계가 없어 비교를 건너뜁니다: before={before}, after={after}")
        return

    cnt_rate = (1 - after['file_cnt'] / before['file_cnt']) * 100
    size_rate = (1 - after['size_bytes'] / before['size_bytes']) * 100

    lines = [
        "",
        f"[ Merge 전후 파일 비교 ] {metadata['db_name']}.{metadata['table_name']}",
        "partition | before count | after count | before size | after size",
        f"{part1_column}={target_date} | {before['file_cnt']:,} | {after['file_cnt']:,} | {size_format(before['size_bytes'])} | {size_format(after['size_bytes'])}",
        f"파일 감소율: {cnt_rate:.1f}% | 사이즈 감소율: {size_rate:.1f}%",
        ""
    ]

    log.info("\n".join(lines))



@task(retries=retry_count, retry_delay=timedelta(seconds=retry_delay_seconds))
def get_partitions_task(metadata):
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

    log.info(f"manifest 파티션 {len(partition_list)}개 로드 완료: {partition_list}")

    return partition_list


@task
def swap_refresh_task(cluster_list, partition_list, metadata):
    base_path = metadata['save_path']
    temp_path = metadata['temp_path']
    backup_path = metadata['backup_path']
    db_name = metadata['db_name']
    table_id = metadata['table_id']
    table_name = metadata['table_name']
    part1_column = metadata['partition_cols'][0]
    target_date = metadata['target_date']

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
        for partition_dict in partition_list:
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
                    failed_partitions_map[cluster] = [_partition_spec(partition_dict) for partition_dict in partition_list]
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
    log_before = log_before_count_task.override(task_id="count_before")(metadata, cluster_list)
    livy_job = livy_task(metadata)
    check_new_file = check_new_file_task(metadata, log_before)
    compare_file_stats = compare_file_stats_task(metadata)
    partition_list = get_partitions_task(metadata)
    swap_refresh = swap_refresh_task(cluster_list, partition_list, metadata)

    cluster_list >> log_before >> livy_job >> check_new_file >> compare_file_stats >> partition_list >> swap_refresh


def create_daily_dag(dag_id, config_variable, schedule):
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
        max_active_runs=1,
        max_active_tasks=5,
        tags=["daily","livy","merge"]
    )
    def daily_merge_dag():
        refresh_flags_dict = load_refresh_flags_task()
        table_config_list = Variable.get(config_variable, deserialize_json=True, default=[])

        # Variable이 비어있으면 태스크 없이 DAG만 생성됨 (정상 동작)
        for table_config in table_config_list:
            table_id = table_config['table_id']
            table_group.override(group_id=f"table_{table_id}")(table_config, refresh_flags_dict)

    return daily_merge_dag()


# ─────────────────────────────────────────────────────────────────────────────
# DAG 목록
# 테이블이 많아 실행 시각을 분산할 경우 아래에 한 줄씩 추가한다.
# 동일 테이블이 여러 Variable에 중복 등록되지 않도록 운영 관리 필요.
# ─────────────────────────────────────────────────────────────────────────────
create_daily_dag('Small-File-Merge-Daily-2am', 'daily_table_2am_config', '0 2 * * *')
create_daily_dag('Small-File-Merge-Daily-3am', 'daily_table_3am_config', '0 3 * * *')
