# Airflow DAGs

Impala 테이블의 소파일(Small File)을 병합하는 Airflow 3 DAG 모음.

## 개요

Impala 테이블에 누적된 소파일을 Spark(Livy)로 병합하고, HDFS swap 및 Impala partition refresh를 수행한다.

```
Impala(base) count → Spark(Livy) 병합 → HDFS temp 저장
    → HDFS swap(base ↔ temp) → Impala partition refresh → after_count 검증
```

- **일별 병합**: 매일 새벽 지정 시각에 N일 전(보통 전날) 파티션 병합
- **월별 병합**: 수동 트리거 시 N개월 전(보통 전월) 전체 파티션 병합

## 디렉토리 구조

```
airflow/
├── common/                  # 공통 wrapper 모듈 (수정 금지)
│   ├── Impyla_wrapper.py    # Impala 쿼리 실행 (서버에는 impyla_wrapper.py로 배포)
│   ├── livy_wrapper.py      # Livy 배치 생성/조회/대기
│   └── postgres_wrapper.py  # PostgreSQL 쿼리 실행
└── merge/                   # 소파일 병합 DAG
    ├── merge_daily_dag.py             # 일별 병합 DAG
    ├── merge_monthly_dag.py           # 월별 병합 DAG
    ├── merge_monthly_parallel_dag.py  # 월별 병합 DAG (동시 실행 제한)
    └── ops_manual.md                  # 운영 매뉴얼
```

## DAG 목록

| DAG ID | 유형 | 스케줄 | Airflow Variable |
|---|---|---|---|
| `Small-File-Merge-Daily-2am` | 일별 | 매일 02:00 | `daily_table_2am_config` |
| `Small-File-Merge-Daily-3am` | 일별 | 매일 03:00 | `daily_table_3am_config` |
| `Small-File-Merge-Monthly` | 월별 | 수동 트리거 | `monthly_merge_table_config` |
| `Small-File-Merge-Monthly-Parallel` | 월별 (Livy 5개, swap/refresh 20개로 제한) | 수동 트리거 | `monthly_merge_table_config` |

두 월별 DAG는 Variable과 temp/backup 경로를 공유하므로 동시에 실행하지 않는다.

## 문서

| 문서 | 내용 |
|---|---|
| [merge/ops_manual.md](merge/ops_manual.md) | Variable 설정, 테이블/DAG 추가, 장애 대응, 수동 복구, 모니터링 |
| [CLAUDE.md](CLAUDE.md), [merge/CLAUDE.md](merge/CLAUDE.md), [common/CLAUDE.md](common/CLAUDE.md) | 코드 구조와 수정 규칙 |
