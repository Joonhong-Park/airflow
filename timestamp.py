import re
from concurrent.futures import ThreadPoolExecutor
from pyspark.sql.functions import (
    broadcast, coalesce, col, concat, expr,
    input_file_name, lit, raise_error, when,
)
from pyspark.sql.types import TimestampType

df = spark.read.option("basePath", basepath).parquet(load_path)
timestamp_columns = [
    f.name for f in df.schema.fields if isinstance(f.dataType, TimestampType)
]
transformed_df = df

if timestamp_columns:
    jvm = spark._jvm
    hadoop_conf = spark._jsc.hadoopConfiguration()
    true_pattern = re.compile(r"TIMESTAMP\(\w+,\s*true\)")

    def read_flag(file_uri: str) -> tuple[str, bool]:
        """footer만 읽어 true 파일 여부 반환"""
        hadoop_path = jvm.org.apache.hadoop.fs.Path(jvm.java.net.URI(file_uri))
        input_file = jvm.org.apache.parquet.hadoop.util.HadoopInputFile.fromPath(
            hadoop_path, hadoop_conf
        )
        reader = jvm.org.apache.parquet.hadoop.ParquetFileReader.open(input_file)
        try:
            schema_str = reader.getFooter().getFileMetaData().getSchema().toString()
        finally:
            reader.close()
        return file_uri, bool(true_pattern.search(schema_str))

    # part- 파일은 footer 검사 제외
    targets = [f for f in df.inputFiles() if "/part-" not in f]
    with ThreadPoolExecutor(max_workers=32) as pool:
        flags = list(pool.map(read_flag, targets))

    flag_df = spark.createDataFrame(flags, "source_file_path string, is_true boolean")
    transformed_df = df.withColumn("source_file_path", input_file_name()).join(
        broadcast(flag_df), "source_file_path", "left"
    )

    # part- 또는 true 파일은 그대로, 플래그를 못 찾은 파일은 실패 처리
    keep_as_is = when(col("source_file_path").like("%/part-%"), lit(True)).otherwise(
        coalesce(
            col("is_true"),
            raise_error(concat(lit("플래그 없음: "), col("source_file_path"))).cast("boolean"),
        )
    )

    for ts_col in timestamp_columns:
        transformed_df = transformed_df.withColumn(
            ts_col,
            when(keep_as_is, col(ts_col)).otherwise(col(ts_col) - expr("INTERVAL 9 HOURS")),
        )

    transformed_df = transformed_df.drop("source_file_path", "is_true")