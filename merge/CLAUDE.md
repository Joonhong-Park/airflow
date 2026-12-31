# merge

소파일 병합(Small File Merge) DAG 모음. 운영 절차(Variable 설정, 장애 대응, 수동 복구, 모니터링)는
[ops_manual.md](ops_manual.md)를 기준으로 한다. 이 문서는 코드 수정 시 알아야 할 구현 규칙만 다룬다.

## 파일

| 파일 | 역할 |
|---|---|
| `merge_daily_dag.py` | 일별 병합 DAG (`Small-File-Merge-Daily-2am`, `3am`) |
| `merge_monthly_dag.py` | 월별 병합 DAG (`Small-File-Merge-Monthly`, 수동 트리거 전용) |
| `merge_monthly_parallel_dag.py` | 동시 실행을 제한한 월별 병합 DAG (`Small-File-Merge-Monthly-Parallel`, 수동 트리거 전용) |
| `ops_manual.md` | 운영 매뉴얼 |

새 DAG는 각 파일 하단에 `create_daily_dag()` / `create_monthly_dag()` / `create_monthly_parallel_dag()` 호출
한 줄을 추가한다. 세 파일은 서로 import하지 않으며, 상수·태스크 구현이 중복되어 있으므로 한쪽을 고치면 나머지도 확인한다.

## 모듈 상수 (세 파일 동일)

| 상수 | 값 | 용도 |
|---|---|---|
| `pg_conn_id` | `postgres_db` | `table_meta`, `merge_log` |
| `base_impala_cluster` | `cluster1` | before count 우선 조회 클러스터 |
| `livy_cluster` | `cluster2` | Livy 배치 제출/조회 connection |
| `livy_queue` | `impalaetl` | YARN 큐 |
| `impala_refresh_variable` | `impala_refresh_flags` | 클러스터별 refresh 여부 |
| `merge_pyspark_script` | `hdfs://path1.com/impala/merge/script_small_files_merge.py` | Spark 병합 스크립트 |
| `merge_workspace_path` | `hdfs://path1.com/impala/merge` | temp/backup 루트 |
| `DOMAIN_PATH_MAP` | `path1`~`path3` | domain → HDFS base URL |
| `retry_count` / `retry_delay_seconds` | `3` / `60` | 태스크 공통 retry |
| `refresh_api_retries` / `refresh_api_retry_sleep_seconds` / `refresh_api_timeout_seconds` | `3` / `5` / `60` | refresh API 파티션당 재시도·간격·timeout |
| `count_retries` / `count_retry_sleep_seconds` | `3` / `30` | 클러스터별 after count 재시도·간격 |
| `livy_register_wait_seconds` | `5` | Livy 배치 제출 후 등록 대기 |

`merge_monthly_parallel_dag.py`에만 있는 상수: `livy_max_active`(5), `swap_max_active`(20), `map_label_template`(매핑 태스크 표시 이름).

모듈 헬퍼(세 파일 동일): `_hdfs(*args, check=False)`(hdfs dfs 실행), `_hdfs_count(path)`(`-count` 결과 파싱,
실패 시 빈 dict), `_partition_spec(dict)`(Impala partition spec 문자열). HDFS 호출은 이 헬퍼를 통해서 한다.

## DAG 설정

| | daily | monthly, monthly parallel |
|---|---|---|
| schedule | `0 2 * * *`, `0 3 * * *` | `None` (수동 트리거) |
| Variable | `daily_table_{H}am_config` | `monthly_merge_table_config` |
| 대상 계산 | `data_interval_end`(KST) − `days_ago`일 | `data_interval_end`(KST) − `months_ago`개월의 1일~말일 |
| `max_active_tasks` | 5 | 20 |

공통: `catchup=False`, `max_active_runs=1`, `depends_on_past=False`, `weight_rule=UPSTREAM`,
`on_failure_callback=dag_failure_alarm`. daily/monthly는 `table_group` 내부가 직렬이므로 `max_active_tasks`가 사실상
동시 처리 테이블 수 상한이다. pool은 사용하지 않는다.

## 태스크 흐름

```
load_refresh_flags_task
    └─ table_group (group_id=table_{table_id})
        daily:   get_metadata_task → impala_health_check_task → count_before → livy_task
                 → check_new_file_task → compare_file_stats_task → get_partitions_task → swap_refresh_task
        monthly: get_metadata_task → impala_health_check_task → log_before_count_task → livy_task
                 → compare_file_stats_task → get_partitions_task → swap_refresh_task[0..N-1]
```

monthly parallel은 2단계 구조다. 태스크 내용은 monthly와 같다.

```
load_refresh_flags_task, load_table_config_task
    └─ table_group (테이블별 매핑): get_metadata_task → ... → get_partitions_task
        └─ collect_swap_targets_task → swap_refresh_task ((테이블, 날짜)별 매핑)
```

- `table_group`을 `.expand()`로 매핑해 모든 테이블이 같은 task_id를 쓴다. 그래야 `max_active_tis_per_dagrun`이 테이블
  전체에 적용된다 (pool을 쓸 수 없는 환경). 그룹을 테이블별 `override(group_id=...)`로 바꾸면 제한이 풀린다.
- 매핑된 그룹 안에서는 다시 매핑할 수 없으므로 `swap_refresh_task`는 그룹 밖에 둔다.
- `load_table_config_task`: 테이블 목록 Variable을 실행 시점에 읽는다 (daily/monthly는 파싱 시점).
- `collect_swap_targets_task`: `trigger_rule="none_failed"`. 테이블이 하나라도 실패하면 실행되지 않고, skip된 테이블은 제외한다.
- 매핑 태스크의 표시 이름은 태스크 맨 앞에서 `_set_map_label()`로 지정한다. `map_index_template`에서 `task.op_kwargs`를 읽으면
  위치 인자로 호출했을 때 이름을 만들다가 태스크가 실패하므로 쓰지 않는다.

- `get_metadata_task`: `table_meta`에서 `db_name, table_name, save_path, partitions, domain` 조회 후 경로·날짜 계산.
  `data_interval_end=None` 기본값이 있어야 context 주입이 동작한다.
- `impala_health_check_task`: flag가 true인 클러스터마다 `show tables in {db} like '{table}_t'`.
  테이블 없음 → 즉시 fail, 연결 실패 → retry, true인 클러스터가 없으면 fail. 통과한 클러스터 목록을 반환한다.
- before count: health check를 통과한 클러스터 목록을 받아, `cluster1`이 있으면 `cluster1`, 없으면 첫번째
  클러스터에서 조회한다 (flag=false 클러스터는 사용하지 않음). 연결 실패와 `merge_log` 기록 실패는 retry.
  - daily(`count_before`): 단일 날짜 `count(*)`. `None`/빈 결과 → fail, `0` → skip(이후 전체 skip).
    시작 시각을 cutoff_time으로 반환한다.
  - monthly(`log_before_count_task`): 월 범위 `GROUP BY` 날짜별 count를 bulk upsert. 결과 없음 → skip.
  - upsert는 `before_count`만 갱신 (`after_count` 보존).
- `livy_task`: 배치명 `Small-file-merge-{daily|monthly}-{table_name}_{YYYYmmdd_HHMMSS}`로 제출 →
  이름으로 batch id 조회 → `wait()` → `SUCCESS`가 아니면 fail.
  리소스: driver 10G/4core, executor 10G/5core × 10, `int96RebaseMode*=LEGACY`, AQE on.
- `check_new_file_task` (daily 전용): `hdfs dfs -ls -d`(날짜 디렉토리 자신)와 `hdfs dfs -ls -R`(하위 디렉토리)
  결과에서 cutoff_time − 1분 이후 mtime을 가진 디렉토리가 있으면 즉시 fail (swap 시 신규 데이터가 backup으로
  밀려나는 것을 방지). 날짜 파티션만 있는 테이블도 감지된다. HDFS 조회 실패는 retry.
- `compare_file_stats_task`: `hdfs dfs -count`로 base/temp의 파일 수·크기를 비교해 로그만 남긴다.
  통계를 얻지 못하면 경고 후 넘어간다 (병합을 막지 않음).
- `get_partitions_task`: `{temp_path}/manifest/*.json`을 읽는다. daily는 파티션 목록, monthly는
  `[{"target_date": ..., "partitions": [...]}]`로 날짜별 그룹화하여 `expand_kwargs()`에 넘긴다.
- `swap_refresh_task`: 아래 참고.

## swap_refresh_task

1. `hdfs dfs -ls -d`로 temp 날짜 경로를 확인한다. 경로가 없으면 swap 완료로 보고 refresh로 진행 (retry 안전성),
   그 밖의 HDFS 오류면 fail (`-test`는 둘을 구분하지 못하므로 쓰지 않는다).
2. HDFS swap: `base → backup`, `temp → base`. 실패 시 `backup → base` 롤백, 롤백도 실패하면 수동 복구 명령을 로그로 남김.
   `base → backup`이 실패하면 swap 도중 중단된 경우를 위해 `backup → base` 복구 명령을 로그로 안내한다.
3. refresh 1단계: 클러스터별 `HttpHook(http_conn_id=f'http_{cluster}_impala')`로
   `GET /api/partition/refresh?dbName=&tableName={table}_t&partitionName=` 병렬 호출, 파티션당 3회(5초 간격).
4. refresh 2단계: API로 실패한 파티션만 메인 스레드에서 순차로 `impala_query("refresh ...")` fallback.
5. 클러스터별 `count(*)` (3회, 30초 간격) → 클러스터 간 불일치 시 `AirflowException`.
6. `merge_log.after_count` 업데이트.

`impala_query`는 실패해도 예외를 올리지 않으므로 fallback refresh 실패는 5단계 count에서 드러난다.

## retry 정책

- `swap_refresh_task`를 제외한 모든 태스크: `retries=3`, `retry_delay=60s`.
- 일시적 장애는 `AirflowException`으로 올려 retry한다: Impala 연결 실패, `merge_log` 기록 실패,
  Livy 제출 실패/RUNNING 미도달(wrapper가 배치를 kill하므로 재제출 안전), HDFS 조회·manifest 읽기 실패.
- 다시 해도 결과가 같은 오류는 `AirflowFailException`으로 즉시 fail한다: Variable/`table_meta`/domain/설정 키
  오류, 테이블 없음, active 클러스터 없음, 신규 파일 감지, manifest 비어 있음·파싱 실패.
- Livy 제출 이후 단계(batch id/객체 조회 실패, Spark 최종 상태 ≠ `SUCCESS`)는 retry하지 않는다.
  Spark가 이미 실행 중일 수 있어 재제출하면 같은 temp 경로에 중복으로 쓰게 된다.
- `swap_refresh_task`는 retry 없음. 재실행은 운영자가 clear한다.

## HDFS 경로

- base: `{domain_path}{save_path}/{table_name}` (`save_path`는 `/`로 시작)
- temp: `{merge_workspace_path}/temp/{table_name}`
- backup: `{merge_workspace_path}/backup/{table_name}`

## 주의사항

- `common/` 아래 파일은 수정하지 않는다.
- 같은 테이블을 daily/monthly에서 동시에 돌리지 않는다 (temp/backup 경로가 테이블명 기준으로 공유됨).
- 같은 `table_id`를 여러 Variable에 중복 등록하지 않는다.
- monthly와 monthly parallel은 Variable과 temp/backup 경로를 공유하므로 동시에 실행하지 않는다.
- `DOMAIN_PATH_MAP` 등 중복 상수는 세 파일 모두 수정한다.
