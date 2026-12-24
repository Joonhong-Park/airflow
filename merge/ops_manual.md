# 소파일 병합(Small File Merge) 운영 매뉴얼

> 대상 독자: 데이터 엔지니어링 팀. Airflow 3 기준.

---

## 목차

1. [개요](#1-개요)
2. [아키텍처](#2-아키텍처)
3. [DAG 목록 및 실행](#3-dag-목록-및-실행)
4. [Airflow Variables 설정](#4-airflow-variables-설정)
5. [테이블 추가 / 변경](#5-테이블-추가--변경)
6. [DAG 추가](#6-dag-추가)
7. [장애 대응](#7-장애-대응)
8. [수동 복구 절차 (HDFS)](#8-수동-복구-절차-hdfs)
9. [모니터링](#9-모니터링)
10. [주의사항 및 운영 규칙](#10-주의사항-및-운영-규칙)

---

## 1. 개요

Impala 테이블에 누적된 소파일(Small File)을 병합하여 쿼리 성능을 개선한다.

- **일별 병합**: 매일 새벽 지정 시각에 N일 전(보통 전날) 파티션을 병합
- **월별 병합**: 운영자가 수동 트리거하면 N개월 전(보통 전월) 전체 파티션을 병합

병합 흐름 요약:

```
Impala(base) count → Spark(Livy)로 병합 → HDFS temp 저장
    → HDFS swap(base ↔ temp) → Impala partition refresh → after_count 검증
```

---

## 2. 아키텍처

### 2.1 컴포넌트

| 컴포넌트 | Airflow connection | 역할 |
|---|---|---|
| Airflow 3 | - | DAG 스케줄링 및 태스크 오케스트레이션 |
| Livy (Spark) | `cluster2` (큐 `impalaetl`) | 소파일 병합 실행 |
| Impala | `impala_refresh_flags`의 클러스터 (before count는 `cluster1` 우선) | 테이블 조회, count |
| Impala refresh API | `http_{cluster}_impala` | partition refresh (실패 시 Impala 직접 연결로 대체) |
| HDFS | - | base / temp / backup 경로 관리 |
| PostgreSQL | `postgres_db` | 테이블 메타정보(`table_meta`) 및 병합 로그(`merge_log`) |

### 2.2 HDFS 경로 구조

| 경로 | 위치 | 설명 |
|---|---|---|
| base | `{domain_path}{save_path}/{table_name}` | 실제 서비스 데이터 경로 |
| temp | `hdfs://path1.com/impala/merge/temp/{table_name}` | Spark 병합 결과 임시 저장 |
| backup | `hdfs://path1.com/impala/merge/backup/{table_name}` | swap 전 기존 데이터 백업 |

`domain_path`는 `table_meta.domain` 값으로 정해진다 (`path1`~`path3` → `hdfs://path{N}.com/impala`).

### 2.3 PostgreSQL 테이블

**table_meta** — 병합 대상 테이블 메타정보

| 컬럼 | 설명 |
|---|---|
| `table_id` | 테이블 식별자 (Variable의 `table_id`와 매핑) |
| `db_name` | Impala 데이터베이스명 |
| `table_name` | Impala 테이블명 (Impala 내부는 `{table_name}_t`) |
| `save_path` | HDFS 저장 경로 (`/`로 시작) |
| `partitions` | 파티션 컬럼 목록 (콤마 구분, 첫번째가 날짜 컬럼, 최대 2개) |
| `domain` | 도메인 식별자 (`path1`, `path2`, `path3`) |

**merge_log** — 병합 전후 row count 기록 (`(table_id, target_date)` 유니크)

| 컬럼 | 설명 |
|---|---|
| `table_id` | 테이블 식별자 |
| `target_date` | 병합 대상 날짜 |
| `before_count` | 병합 전 row count |
| `after_count` | 병합 후 row count (재실행해도 before 기록 시 초기화되지 않음) |
| `create_time` | 최초 기록 시각 |
| `update_time` | 최종 업데이트 시각 |

---

## 3. DAG 목록 및 실행

| DAG ID | 유형 | 스케줄 | Airflow Variable | 동시 처리 태스크 |
|---|---|---|---|---|
| `Small-File-Merge-Daily-2am` | 일별 | 매일 02:00 | `daily_table_2am_config` | 5 |
| `Small-File-Merge-Daily-3am` | 일별 | 매일 03:00 | `daily_table_3am_config` | 5 |
| `Small-File-Merge-Monthly` | 월별 | 수동 트리거 | `monthly_merge_table_config` | 20 |
| `Small-File-Merge-Monthly-Parallel` | 월별 (동시 실행 제한) | 수동 트리거 | `monthly_merge_table_config` | 20 (Livy 5, swap/refresh 20) |

- 모든 DAG: `catchup=False`, `max_active_runs=1` (동일 DAG 중복 실행 방지).
- 대상 날짜는 실행 시점(`data_interval_end`, KST) 기준으로 계산한다.
- **월별 DAG 실행 방법**: Airflow UI에서 `Small-File-Merge-Monthly` → Trigger. 트리거 시각 기준
  `months_ago`개월 전 1일~말일이 병합 대상이다. 다른 달을 처리하려면 Variable의 `months_ago`를 조정한다.
- 두 월별 DAG는 Variable과 temp/backup 경로를 공유하므로 **동시에 실행하지 않는다**. 테이블이 많아 Livy와 refresh
  동시 실행 수를 제한해야 하면 `Small-File-Merge-Monthly-Parallel`을 사용한다 ([3.1](#31-small-file-merge-monthly-parallel)).

### 태스크 흐름 (테이블별 `table_{table_id}` 그룹)

| 순서 | 일별 | 월별 |
|---|---|---|
| 1 | `get_metadata_task` | `get_metadata_task` |
| 2 | `impala_health_check_task` | `impala_health_check_task` |
| 3 | `count_before` | `log_before_count_task` |
| 4 | `livy_task` | `livy_task` |
| 5 | `check_new_file_task` | - |
| 6 | `compare_file_stats_task` | `compare_file_stats_task` |
| 7 | `get_partitions_task` | `get_partitions_task` |
| 8 | `swap_refresh_task` | `swap_refresh_task[0..N-1]` (날짜별) |

맨 앞에 DAG 공통 `load_refresh_flags_task`가 실행된다. `Small-File-Merge-Monthly-Parallel`은 구조가 다르므로 아래를 참고한다.

### 3.1 Small-File-Merge-Monthly-Parallel

모든 테이블의 병합이 성공한 뒤에 swap/refresh를 시작한다. 테이블별 태스크 내용은 `Small-File-Merge-Monthly`와 같다.

```
load_refresh_flags_task, load_table_config_task
  → table_group (테이블마다 1개, Livy 동시 최대 5개)
      get_metadata → impala_health_check → log_before_count → livy → compare_file_stats → get_partitions
  → collect_swap_targets_task (모든 테이블이 성공해야 실행. 데이터가 없어 skip된 테이블은 제외)
  → swap_refresh_task ((테이블, 날짜)마다 1개, 동시 최대 20개): swap → refresh → count
```

- 동시 실행 수는 `merge_monthly_parallel_dag.py`의 `livy_max_active`, `swap_max_active`로 조정한다. `swap_max_active`를
  20보다 크게 하려면 DAG의 `max_active_tasks`도 함께 올려야 한다.
- 태스크 1개는 클러스터마다 refresh 또는 count를 1개만 실행하므로, 클러스터당 동시 요청은 `swap_max_active` 이하이다.
- 제한은 이 DAG의 실행 1건 기준이다. 같은 시간에 다른 DAG가 돌면 그만큼 더해진다.
- 한 테이블이라도 병합에 실패하면 전체 swap이 시작되지 않는다. 원인 조치 후 실패한 태스크를 Downstream까지 Clear한다.
- (테이블 × 날짜) 수는 Airflow `max_map_length`(기본 1024)를 넘을 수 없다. 31일 기준 테이블 33개까지이다.
- 모든 테이블의 병합 결과가 swap 전까지 temp에 쌓이므로 HDFS 여유 공간을 확인한다.

---

## 4. Airflow Variables 설정

### 4.1 impala_refresh_flags

클러스터별 health check / refresh / count 대상 여부. DAG 시작 시 로드.

```json
[
  {"cluster": "cluster1", "flag": true},
  {"cluster": "cluster2", "flag": true},
  {"cluster": "cluster3", "flag": false}
]
```

- `flag: true` — health check 후 refresh 및 count 수행
- `flag: false` — 해당 클러스터 skip (점검 중인 클러스터 임시 제외 등). health check, before count, refresh,
  after count 모두에서 제외된다. `cluster1`을 끄면 before count는 flag가 true인 첫번째 클러스터에서 조회한다.
- active 클러스터가 하나도 없으면 `impala_health_check_task`가 fail
- refresh API connection `http_{cluster}_impala`가 각 클러스터마다 등록되어 있어야 함

### 4.2 일별 테이블 설정 (`daily_table_{H}am_config`)

```json
[
  {"table_id": 1, "days_ago": 1, "sort_columns": "col1,col2", "compression": "snappy"},
  {"table_id": 2, "days_ago": 1, "compression": "zstd"}
]
```

| 필드 | 필수 | 설명 |
|---|---|---|
| `table_id` | ✓ | `table_meta.table_id`와 매핑 |
| `days_ago` | ✓ | 실행일 기준 N일 전 파티션 병합 (보통 1) |
| `sort_columns` | - | Spark 정렬 컬럼 (콤마 구분). 미입력 시 정렬 없음 |
| `compression` | - | 압축 형식. 기본값 `snappy` |

### 4.3 월별 테이블 설정 (`monthly_merge_table_config`)

```json
[
  {"table_id": 1, "months_ago": 1, "sort_columns": "col1,col2", "compression": "snappy"}
]
```

| 필드 | 필수 | 설명 |
|---|---|---|
| `table_id` | ✓ | `table_meta.table_id`와 매핑 |
| `months_ago` | ✓ | 트리거 시점 기준 N개월 전 한 달 전체 병합 (보통 1) |
| `sort_columns` | - | 위와 동일 |
| `compression` | - | 위와 동일 |

Variable 내용은 DAG 파싱 시점에 읽혀 테이블별 태스크 그룹이 만들어진다. `Small-File-Merge-Monthly-Parallel`은 DAG 실행 시
`load_table_config_task`가 한 번 읽으므로, 실행 중에 Variable을 바꿔도 진행 중인 작업에는 영향이 없다.

---

## 5. 테이블 추가 / 변경

### 5.1 신규 테이블 병합 추가

**Step 1.** PostgreSQL `table_meta`에 테이블 등록

```sql
INSERT INTO table_meta (table_id, db_name, table_name, save_path, partitions, domain)
VALUES (
    10,                -- 신규 table_id (기존과 중복 불가)
    'mydb',
    'my_table',
    '/mydb/my_table',  -- '/'로 시작
    'dt,hour',         -- 첫번째가 날짜 컬럼
    'path1'
);
```

**Step 2.** Airflow Variable에 항목 추가 (Airflow UI → Admin → Variables)

```json
[{"table_id": 10, "days_ago": 1, "compression": "snappy"}]
```

**Step 3.** Impala에서 테이블 존재 여부 확인

```sql
SHOW TABLES IN mydb LIKE 'my_table_t';
```

health check가 `{table_name}_t` 형식으로 조회하므로 Impala 테이블명이 일치해야 한다.

### 5.2 테이블 제거

1. 해당 Variable에서 `table_id` 항목 삭제
2. `table_meta`에서 행 삭제 (선택, 이력 보존 목적으로 유지 가능)

### 5.3 compression / sort_columns 변경

Variable의 해당 항목 수정 후 다음 실행부터 반영된다. 재기동 불필요.

---

## 6. DAG 추가

### 6.1 일별 DAG 추가 (새 시각)

`merge_daily_dag.py` 하단에 한 줄 추가 후 Variable `daily_table_4am_config` 등록:

```python
create_daily_dag('Small-File-Merge-Daily-4am', 'daily_table_4am_config', '0 4 * * *')
```

### 6.2 월별 DAG 추가

`merge_monthly_dag.py` 하단에 한 줄 추가 후 해당 Variable 등록 (schedule `None`이면 수동 트리거 전용):

```python
create_monthly_dag('Small-File-Merge-Monthly-Etc', 'monthly_merge_table_config_etc', None)
```

동시 실행 제한이 필요하면 `merge_monthly_parallel_dag.py`에 `create_monthly_parallel_dag(...)`를 같은 방식으로 추가한다.

### 6.3 새 도메인 추가

`merge_daily_dag.py`, `merge_monthly_dag.py`, `merge_monthly_parallel_dag.py` 세 파일의 `DOMAIN_PATH_MAP`을 모두 수정:

```python
DOMAIN_PATH_MAP = {
    "path1": "hdfs://path1.com/impala",
    "path2": "hdfs://path2.com/impala",
    "path3": "hdfs://path3.com/impala",
    "path4": "hdfs://path4.com/impala",  # 추가
}
```

---

## 7. 장애 대응

### 7.0 retry 동작

- `swap_refresh_task`를 제외한 태스크는 `retries=3`, 60초 간격.
- 자동 retry되는 실패: Impala 연결 실패, `merge_log` 기록 실패, Livy 제출 실패/RUNNING 미도달, HDFS 조회·manifest 읽기 실패.
- 즉시 fail(retry 없음)되는 실패: 설정 오류(Variable, `table_meta`, domain, `days_ago`/`months_ago`), 테이블 없음,
  active 클러스터 없음, 신규 파일 감지, manifest 비어 있음/파싱 실패, Livy 제출 이후 조회 실패, Spark 작업 실패.
- `swap_refresh_task`는 retry가 없다. 원인 조치 후 해당 태스크를 **Clear**하여 재실행한다
  (temp 경로가 이미 없으면 swap을 건너뛰고 refresh부터 진행하므로 안전하다).

### 7.1 태스크별 실패 원인 및 조치

#### `load_refresh_flags_task`

| 원인 | 조치 |
|---|---|
| Variable `impala_refresh_flags` 없음 또는 파싱 오류 | Airflow UI에서 Variable 내용 확인 및 수정 |

#### `load_table_config_task` (`Small-File-Merge-Monthly-Parallel`)

| 원인 | 조치 |
|---|---|
| Variable `monthly_merge_table_config` JSON 파싱 오류 | Airflow UI에서 Variable 내용 확인 및 수정 후 Clear. Variable이 없거나 비어 있으면 아무 작업 없이 성공한다 |

#### `get_metadata_task`

| 원인 | 조치 |
|---|---|
| `table_meta`에 `table_id` 없음 | `table_meta` 등록 여부 확인 |
| `not support domain` | `table_meta.domain` 값 또는 `DOMAIN_PATH_MAP` 확인 |
| `days_ago` / `months_ago` 키 없음 | Variable 항목 확인 |

#### `impala_health_check_task`

| 원인 | 조치 |
|---|---|
| Impala 연결 실패 (자동 retry 후에도 실패) | 해당 클러스터 상태 확인. 점검 중이면 `impala_refresh_flags`에서 `flag: false` 처리 |
| `{db}.{table}_t 테이블 없음` | Impala 테이블 존재 여부, `table_meta`의 `db_name`/`table_name` 확인 |
| active 클러스터 없음 | 최소 1개 이상 `flag: true`로 설정 |

#### `count_before` (일별) / `log_before_count_task` (월별)

| 원인 | 조치 |
|---|---|
| Impala 연결 오류 (자동 retry 후에도 실패) | 로그의 `before count 조회 클러스터` 상태 확인. 점검 중이면 `flag: false` 처리 후 Clear |
| 대상 날짜/월 데이터 없음 (skipped) | 정상 동작. 이후 태스크 전체 skip |
| `merge_log` 기록 실패 (자동 retry 후에도 실패) | PostgreSQL 연결 상태 확인 |

#### `livy_task`

| 원인 | 조치 |
|---|---|
| 배치 제출 실패 또는 120초 내 RUNNING 미도달 (자동 retry 후에도 실패) | Livy/YARN 큐(`impalaetl`) 상태 확인 |
| batch id/객체 조회 실패 (retry 없음) | Livy UI에서 해당 배치가 아직 실행 중인지 확인. 끝난 뒤 Clear |
| Spark 작업 실패 (`state != SUCCESS`) | Livy UI에서 배치 로그 확인. 배치명: `Small-file-merge-{daily\|monthly}-{table_name}_{YYYYmmdd_HHMMSS}` |

#### `check_new_file_task` (일별)

| 원인 | 조치 |
|---|---|
| 병합 중 base 경로에 새 파일 유입 감지 | 적재 완료 후 `count_before`부터 Clear하여 재실행 (swap 시 신규 데이터 유실 방지 목적) |
| source 경로 조회 실패 (자동 retry 후에도 실패) | HDFS 상태 및 base 날짜 경로 존재 여부 확인 |

#### `compare_file_stats_task`

로그 출력용 태스크. 통계를 얻지 못하면 경고만 남기고 다음으로 진행한다.

#### `get_partitions_task`

| 원인 | 조치 |
|---|---|
| manifest 파일 없음 / HDFS 읽기 실패 (자동 retry 후에도 실패) | `livy_task` 성공 여부 확인. `hdfs dfs -ls {temp_path}/manifest/` |
| manifest JSON 파싱 오류 / 비어 있음 | manifest 파일 내용과 Spark 작업 결과 확인 |

#### `collect_swap_targets_task` (`Small-File-Merge-Monthly-Parallel`)

| 원인 | 조치 |
|---|---|
| `upstream_failed` | 병합에 실패한 테이블이 있음. 해당 테이블의 실패 태스크를 조치한 뒤 Downstream까지 Clear |

#### `swap_refresh_task`

| 원인 | 조치 |
|---|---|
| `temp 경로 확인 실패` | HDFS 조회 오류. 데이터는 이동되지 않은 상태이므로 HDFS 상태 확인 후 Clear |
| `base→backup` 이동 실패 | base/backup 경로 상태 확인 (같은 날짜 backup이 이미 있으면 실패함). base에 없고 backup에만 있으면 swap 도중 중단된 것이므로 로그의 복구 명령 실행 후 Clear. [수동 복구 절차](#8-수동-복구-절차-hdfs) 참고 |
| `temp→base` 이동 실패 + 롤백 성공 | 로그의 롤백 완료 메시지 확인 후 원인 분석, Clear |
| `temp→base` 이동 실패 + 롤백 실패 | **수동 복구 필요**. [수동 복구 절차](#8-수동-복구-절차-hdfs) 참고 |
| `다음 클러스터 refresh 실패` | API와 Impala 직접 연결 모두 실패. 클러스터 상태 확인 후 Clear |
| `Count 실패 클러스터` | refresh 미반영 또는 Impala 장애. 클러스터에서 `REFRESH` 직접 실행 후 Clear |
| `클러스터간 count 불일치` | 각 클러스터 count 직접 조회. 복제 지연이면 잠시 후 Clear |
| `merge_log` 업데이트 실패 | PostgreSQL 연결 상태 확인 |

### 7.2 클러스터 점검 시 처리

1. Airflow UI → Admin → Variables → `impala_refresh_flags` 편집
2. 점검 클러스터를 `"flag": false`로 변경
3. 점검 완료 후 `"flag": true`로 복원
4. 점검 기간 실행분은 해당 클러스터 refresh 없이 완료되므로, 필요 시 Impala에서 직접 `REFRESH` 실행

---

## 8. 수동 복구 절차 (HDFS)

롤백까지 실패한 경우 (`base→backup` 성공, `temp→base` 실패, `backup→base` 롤백도 실패) 아래 순서로 복구한다.

```bash
# 1. backup → base 복원 (기존 데이터 복구)
hdfs dfs -mv hdfs://path1.com/impala/merge/backup/{table_name}/{part1}={date} \
             {base_path}/

# 2. (선택) temp 경로 정리
hdfs dfs -rm -r hdfs://path1.com/impala/merge/temp/{table_name}/{part1}={date}
```

```sql
-- 3. Impala partition refresh (refresh 대상 클러스터마다)
REFRESH {db_name}.{table_name}_t PARTITION ({part1}='{date}');
```

복구 후 Airflow에서 해당 태스크를 **Clear**하여 재실행한다.

**swap 도중 태스크가 중단된 경우** (base에 없고 backup과 temp에 있음): 1번만 실행하고 Clear하면 swap부터 다시 진행한다.
이때 temp를 지우면 병합되지 않은 채 swap 완료로 처리되므로 2번은 실행하지 않는다.

> `{base_path}`는 `{domain_path}{save_path}/{table_name}` 형식.

---

## 9. 모니터링

### 9.1 병합 결과 확인 (merge_log)

```sql
-- 특정 테이블의 최근 병합 이력
SELECT target_date, before_count, after_count, update_time
FROM merge_log
WHERE table_id = 1
ORDER BY target_date DESC
LIMIT 10;

-- before/after count가 다른 경우 (병합 전후 row 수는 같아야 정상)
SELECT m.table_id, t.table_name, m.target_date, m.before_count, m.after_count
FROM merge_log m
JOIN table_meta t USING (table_id)
WHERE m.target_date >= CURRENT_DATE - INTERVAL '7 days'
  AND m.after_count <> m.before_count;

-- after_count가 기록되지 않은 경우 (swap/refresh 미완료)
SELECT * FROM merge_log
WHERE after_count = 0 AND before_count > 0
ORDER BY update_time DESC;
```

### 9.2 Airflow UI 확인 포인트

- Grid View에서 테이블 그룹별 성공/실패/skip 확인
- `compare_file_stats_task` 로그: 병합 전후 파일 수·크기와 감소율
- 월별 `swap_refresh_task`: `[0]`, `[1]`, ... 날짜별 인스턴스 개별 확인
- `Small-File-Merge-Monthly-Parallel`: 테이블별 태스크는 `table_group`의 각 태스크에서 테이블명으로, `swap_refresh_task`는
  `{테이블명} {날짜}`로 표시된다
- before count 태스크가 skipped면 해당 날짜/월 데이터 없음

### 9.3 알람

태스크 실패 시 `dag_failure_alarm` 콜백이 `"{dag_id} 작업에 실패하였습니다."` 메시지로 알람을 전송한다.
상세 원인은 Airflow 태스크 로그에서 확인한다.

---

## 10. 주의사항 및 운영 규칙

| 항목 | 내용 |
|---|---|
| 일별/월별 동시 실행 금지 | temp/backup 경로가 테이블명 기준으로 공유되므로, 같은 테이블의 일별 DAG가 도는 시간대(02:00~)에 월별 DAG를 트리거하지 않는다 |
| 월별 DAG 동시 실행 금지 | `Small-File-Merge-Monthly`와 `Small-File-Merge-Monthly-Parallel`은 Variable과 temp/backup 경로가 같으므로 함께 실행하지 않는다 |
| 중복 등록 금지 | 같은 `table_id`를 여러 Variable에 등록하지 않는다. Variable 수정 시 전체 목록 교차 확인 |
| backup 정리 | backup 경로는 자동 정리되지 않는다. 같은 날짜를 다시 병합하려면 기존 backup을 확인 후 정리해야 한다 |
| `DOMAIN_PATH_MAP` 동기화 | `merge_daily_dag.py`, `merge_monthly_dag.py`, `merge_monthly_parallel_dag.py` 세 파일 모두 수정 |
| `common/` 모듈 | 공통 wrapper는 수정하지 않는다 |
