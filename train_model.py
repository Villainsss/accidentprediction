import os
import sys

os.environ['HADOOP_HOME'] = r"C:\hadoop" 
sys.path.append(os.environ['HADOOP_HOME'] + r"\bin")

from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import RandomForestRegressor

spark = SparkSession.builder.appName("OfflineModelTraining").getOrCreate()
spark.sparkContext._jsc.hadoopConfiguration().set("io.nativeio.enable", "false")

# Baca CSV dan pangkas kolom
raw_csv_df = spark.read.csv("US_Accidents.csv", header=True)
raw_df = raw_csv_df.select(
    F.col("ID"), F.col("Start_Time").cast("timestamp"),
    F.col("Temperature(F)").cast("double"), F.col("Visibility(mi)").cast("double"),
    F.col("Humidity(%)").cast("double"), F.col("Weather_Condition"),
    F.col("Junction").cast("boolean"), F.col("Traffic_Signal").cast("boolean")
)

# Agregasi
hourly_df = raw_df.groupBy(F.window("Start_Time", "1 hour").alias("window")).agg(
    F.count("ID").alias("Total_Accidents"),
    F.avg("Temperature(F)").alias("Avg_Temperature"),
    F.avg("Visibility(mi)").alias("Avg_Visibility"),
    F.avg("Humidity(%)").alias("Avg_Humidity"),
    F.sum(F.when(F.col("Weather_Condition").contains("Rain"), 1).otherwise(0)).alias("Rain_Event_Count"),
    F.sum(F.when(F.col("Weather_Condition").contains("Snow"), 1).otherwise(0)).alias("Snow_Event_Count"),
    F.sum(F.col("Junction").cast("integer")).alias("Junction_Count"),
    F.sum(F.col("Traffic_Signal").cast("integer")).alias("Traffic_Signal_Count")
).na.drop()

engineered_df = hourly_df.withColumn("Hour", F.hour(F.col("window.start"))) \
                         .withColumn("DayOfWeek", F.dayofweek(F.col("window.start")))

feature_columns = ["Hour", "DayOfWeek", "Avg_Temperature", "Avg_Visibility", "Avg_Humidity", 
                   "Rain_Event_Count", "Snow_Event_Count", "Junction_Count", "Traffic_Signal_Count"]

assembler = VectorAssembler(inputCols=feature_columns, outputCol="features")
final_df = assembler.transform(engineered_df)

train_data, test_data = final_df.randomSplit([0.8, 0.2], seed=42)

rf = RandomForestRegressor(featuresCol="features", labelCol="Total_Accidents", numTrees=20, seed=42)
rf_model = rf.fit(train_data)

rf_model.write().overwrite().save("model_regresi_lalu_lintas")
print("=== Model Baru Berhasil Disimpan ===")
spark.stop()