import os
import sys
import shutil
import clickhouse_connect
import pandas as pd
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    BooleanType, TimestampType
)
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import RandomForestRegressionModel

# ============================================================
# KONFIGURASI PATH
# ============================================================
checkpoint_dir = "./spark_checkpoint_v1"
if os.path.exists(checkpoint_dir):
    shutil.rmtree(checkpoint_dir)

os.environ['HADOOP_HOME'] = r"C:\hadoop"
sys.path.append(os.environ['HADOOP_HOME'] + r"\bin")

os.environ['PYSPARK_PYTHON']        = r"C:\Users\zuyas\venv_bigdata\Scripts\python.exe"
os.environ['PYSPARK_DRIVER_PYTHON'] = r"C:\Users\zuyas\venv_bigdata\Scripts\python.exe"

# ============================================================
# KONFIGURASI KONEKSI 
# ============================================================
KAFKA_BOOTSTRAP   = "127.0.0.1:9092"
KAFKA_TOPIC       = "us-accidents-topic"
MODEL_PATH        = "model_regresi_lalu_lintas"

# ============================================================
# 1. INISIALISASI SPARK SESSION (Tanpa Driver JDBC)
# ============================================================
spark = SparkSession.builder \
    .appName("RealTimeTraffic") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1") \
    .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
spark.sparkContext._jsc.hadoopConfiguration().set("io.nativeio.enable", "false")

print("[INFO] SparkSession berhasil dibuat.")

# ============================================================
# 2. LOAD MODEL RANDOM FOREST
# ============================================================
rf_model = RandomForestRegressionModel.load(MODEL_PATH)
print(f"[INFO] Model dimuat dari: {MODEL_PATH}")

# ============================================================
# 3. DEFINISI SKEMA DATA DARI KAFKA
# ============================================================
schema = StructType([
    StructField("ID",               StringType(),    True),
    StructField("Start_Time",       TimestampType(), True),
    StructField("Temperature(F)",   DoubleType(),    True),
    StructField("Visibility(mi)",   DoubleType(),    True),
    StructField("Humidity(%)",      DoubleType(),    True),
    StructField("Weather_Condition",StringType(),    True),
    StructField("Junction",         BooleanType(),   True),
    StructField("Traffic_Signal",   BooleanType(),   True)
])

# ============================================================
# 4. BACA STREAM DARI KAFKA
# ============================================================
kafka_raw_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
    .option("subscribe", KAFKA_TOPIC) \
    .option("startingOffsets", "latest") \
    .option("failOnDataLoss", "false") \
    .load()

kafka_json_df = kafka_raw_df \
    .selectExpr("CAST(value AS STRING) as json_str") \
    .select(F.from_json("json_str", schema).alias("data")) \
    .select("data.*")

# ============================================================
# 5. FEATURE ENGINEERING & AGREGASI PER JAM
# ============================================================
# Dipercepat jadi 1 menit agar langsung terlihat outputnya
watermarked_df = kafka_json_df.withWatermark("Start_Time", "5 minutes")

hourly_df = watermarked_df.groupBy(
    F.window("Start_Time", "1 hour")
).agg(
    F.count("ID").alias("Total_Accidents"),
    F.avg("Temperature(F)").alias("Avg_Temperature"),
    F.avg("Visibility(mi)").alias("Avg_Visibility"),
    F.avg("Humidity(%)").alias("Avg_Humidity"),
    F.sum(F.when(F.col("Weather_Condition").contains("Rain"), 1).otherwise(0)).alias("Rain_Event_Count"),
    F.sum(F.when(F.col("Weather_Condition").contains("Snow"), 1).otherwise(0)).alias("Snow_Event_Count"),
    F.sum(F.col("Junction").cast("integer")).alias("Junction_Count"),
    F.sum(F.col("Traffic_Signal").cast("integer")).alias("Traffic_Signal_Count")
)

engineered_df = hourly_df \
    .withColumn("Hour",      F.hour(F.col("window.start"))) \
    .withColumn("DayOfWeek", F.dayofweek(F.col("window.start"))) \
    .na.fill(0)

# ============================================================
# 6. MACHINE LEARNING - PREDIKSI
# ============================================================
feature_columns = [
    "Hour", "DayOfWeek",
    "Avg_Temperature", "Avg_Visibility", "Avg_Humidity",
    "Rain_Event_Count", "Snow_Event_Count",
    "Junction_Count", "Traffic_Signal_Count"
]

assembler  = VectorAssembler(inputCols=feature_columns, outputCol="features", handleInvalid="keep")
ml_ready_df = assembler.transform(engineered_df)
prediction_df = rf_model.transform(ml_ready_df)

db_ready_df = prediction_df.select(
    F.col("window.start").alias("Time_Window"),
    F.col("Total_Accidents").cast("integer"),
    F.col("prediction").cast("float").alias("Prediction"),
    F.col("Hour").cast("integer"),
    F.col("DayOfWeek").cast("integer"),
    F.col("Avg_Temperature").cast("float"),
    F.col("Avg_Visibility").cast("float"),
    F.col("Avg_Humidity").cast("float"),
    F.col("Rain_Event_Count").cast("integer"),
    F.col("Snow_Event_Count").cast("integer"),
    F.col("Junction_Count").cast("integer"),
    F.col("Traffic_Signal_Count").cast("integer")
)

# ============================================================
# 7. FUNGSI TULIS KE CLICKHOUSE (PYTHON NATIVE BYPASS)
# ============================================================
def write_to_clickhouse(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        print(f"[LOG] Batch {batch_id} kosong, dilewati.")
        return

    try:
        # Ubah dataframe Spark ke Pandas agar mudah dibaca Python
        pandas_df = batch_df.toPandas()
        
        # Buka koneksi langsung ke ClickHouse
        client = clickhouse_connect.get_client(
            host='127.0.0.1', 
            port=8123, 
            username='default', 
            password='12345',
            database='traffic_db'
        )
        
        # Eksekusi insert langsung
        client.insert_df('traffic_predictions', pandas_df)
        print(f"[LOG] Batch {batch_id} SUKSES ditulis ke ClickHouse! Jumlah baris: {len(pandas_df)}")
        
    except Exception as e:
        print(f"[ERROR] Batch {batch_id} gagal ditulis: {e}")

# ============================================================
# 8. JALANKAN STREAMING QUERY
# ============================================================
query = db_ready_df.writeStream \
    .outputMode("append") \
    .foreachBatch(write_to_clickhouse) \
    .option("checkpointLocation", checkpoint_dir) \
    .trigger(processingTime="30 seconds") \
    .start()

print("[INFO] Streaming query berjalan. Menunggu data dari Kafka...")
query.awaitTermination()