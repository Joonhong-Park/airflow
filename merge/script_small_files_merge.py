import argparse
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, input_file_name, expr, when
from pyspark.sql.types import TimestampType

log = logging.getLogger(__name__)

def run_merge(spark, save_path, temp_path, start_date, end_date, partition_cols, sort_columns, compression, skip_timestamp_shift):
    part1_column = partition_cols[0]
    load_path = ""

    if start_date == end_date:
        load_path = f"{save_path}/{part1_column}={start_date}"
    else:
        yyyy_mm = start_date[:7]
        load_path = f"{save_path}/{part1_column}={yyyy_mm}-*"

    spark.conf.set("spark.sql.parquet.inferTimestampNTZ.enabled", "false")

    try:
        df = spark.read.option("basePath", save_path).parquet(load_path)

        df_with_filepath = df.withColumn("source_file_path", input_file_name())
        timestamp_columns = [field.name for field in df_with_filepath.schema.fields if isinstance(field.dataType, TimestampType)]

        transformed_df = df_with_filepath
        if timestamp_columns and not skip_timestamp_shift:
            for ts_col in timestamp_columns:
                transformed_df = transformed_df.withColumn(
                    ts_col,
                    when(col("source_file_path").like("%/part-%"), col(ts_col))
                    .otherwise(col(ts_col) - expr("INTERVAL 9 HOURS"))
                )
        transformed_df = transformed_df.drop("source_file_path")

        if compression == "zstd":
            spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "3GB")
        else:
            spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "2GB")

        transformed_df.createOrReplaceTempView("source_data")
        final_df = spark.sql(f"SELECT /*+ REBALANCE({', '.join(partition_cols)}) */ * FROM source_data")

        if sort_columns:
            final_df = final_df.sortWithinPartitions(*partition_cols, *sort_columns)

        final_df.write.partitionBy(*partition_cols).mode("overwrite").option("compression", compression).parquet(temp_path)

        partitions_df = final_df.select(*partition_cols).distinct()
        manifest_path = f"{temp_path}/manifest"

        partitions_df.repartition(1).sort(*partition_cols).write.mode("overwrite").json(manifest_path)

    except Exception as e:
        log.error(e)
        raise e

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--save-path", required=True)
    parser.add_argument("--temp-path", required=True)
    parser.add_argument("--start-date", required=True)
    parser.add_argument("--end-date", required=True)
    parser.add_argument("--partition-cols", required=True)
    parser.add_argument("--sort-columns", required=False, default=None)
    parser.add_argument("--compression", required=True, default='snappy')
    parser.add_argument("--skip-timestamp-shift", required=False, choices=["true", "false"], default="false")
    args = parser.parse_args()

    spark = SparkSession.builder.appName(f"Small-Files-Merge-{args.save_path.split('/')[-1]}").getOrCreate()

    partition_cols_list = [c.strip() for c in args.partition_cols.split(',')]
    sort_columns_list = [c.strip() for c in args.sort_columns.split(',')] if args.sort_columns else None

    run_merge(spark, args.save_path, args.temp_path, args.start_date, args.end_date, partition_cols_list, sort_columns_list, args.compression, args.skip_timestamp_shift == "true")
    spark.stop()

if __name__ == "__main__":
    main()