"""Konfigurasi bersama untuk seluruh notebook (Colab)."""
from pathlib import Path

BASE       = Path("/content")
RAW_DIR    = BASE / "c4_raw"
BRONZE     = BASE / "data/bronze"
BRONZE_SMP = BASE / "data/bronze_sample"
SILVER     = BASE / "data/silver"
GOLD       = BASE / "data/gold"
RESULTS    = BASE / "results"
DRIVE_DIR  = Path("/content/drive/MyDrive/bigdata_c4")

N_SHARDS = 10  # shard C4 en yang diunduh (total mentah 7813 MB)


def build_spark(app_name="c4-pipeline", driver_mem="8g", shuffle_partitions=64):
    """Buat SparkSession lokal dengan konfigurasi standar proyek."""
    from pyspark.sql import SparkSession

    return (SparkSession.builder
            .appName(app_name)
            .master("local[*]")
            .config("spark.driver.memory", driver_mem)
            .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
            .config("spark.sql.files.maxPartitionBytes", str(128 * 1024 * 1024))
            .config("spark.local.dir", "/content/spark-tmp")
            .getOrCreate())
