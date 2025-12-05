from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Cấu hình Packages (Kafka + Postgres + S3)
spark = SparkSession.builder \
    .appName("FraudStreaming") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.6.0,org.apache.hadoop:hadoop-aws:3.3.4") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "admin") \
    .config("spark.hadoop.fs.s3a.secret.key", "password123") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 1. READ KAFKA
df_raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "transactions") \
    .option("startingOffsets", "earliest") \
    .load()

# Lấy string để xử lý
df_string = df_raw.selectExpr("CAST(value AS STRING) as json_str", "timestamp")

# --- NHÁNH 1: LƯU RAW (BRONZE) VÀO MINIO ---
# Lưu nguyên gốc kể cả data lỗi để sau này đối chứng
query_raw = df_string.writeStream \
    .format("parquet") \
    .option("path", "s3a://bronze/transactions_raw") \
    .option("checkpointLocation", "s3a://checkpoints/bronze") \
    .outputMode("append") \
    .start()

# --- NHÁNH 2: CLEAN & FEATURE ENGINEERING ---
schema = StructType([
    StructField("trans_id", StringType()),
    StructField("cc_num", StringType()),
    StructField("merchant", StringType()),
    StructField("amount", StringType()), # Đọc là String để handle lỗi type
    StructField("event_ts", StringType())
])

df_parsed = df_string.select(from_json(col("json_str"), schema).alias("data"), col("timestamp")).select("data.*", "timestamp")

# CLEANING: Chỉ giữ lại dòng có amount hợp lệ (số dương)
df_clean = df_parsed \
    .withColumn("amount_double", col("amount").cast("double")) \
    .filter(col("amount_double").isNotNull() & (col("amount_double") > 0)) \
    .drop("amount") \
    .withColumnRenamed("amount_double", "amount")

# FEATURE ENG: Đếm số giao dịch trong 1 phút qua (Window)
df_features = df_clean \
    .withWatermark("timestamp", "1 minute") \
    .groupBy(window(col("timestamp"), "1 minute"), col("cc_num")) \
    .agg(count("trans_id").alias("tx_count_1min"), avg("amount").alias("avg_amount")) \
    .withColumn("is_fraud", when(col("avg_amount") > 3000, 1).otherwise(0)) # Logic fraud giả

# OUTPUT: Ghi Silver (MinIO) và Postgres
def write_batch(df, epoch_id):
    # 1. Ghi Silver
    df.write.mode("append").parquet("s3a://silver/features")
    
    # 2. Ghi Postgres
    df.select("cc_num", "tx_count_1min", "avg_amount", "is_fraud") \
      .write \
      .format("jdbc") \
      .option("url", "jdbc:postgresql://postgres:5432/fraud_db") \
      .option("dbtable", "fraud_report") \
      .option("user", "myuser") \
      .option("password", "mypass") \
      .option("driver", "org.postgresql.Driver") \
      .mode("append") \
      .save()
    print(f"Batch {epoch_id} processed.")

query_clean = df_features.writeStream \
    .foreachBatch(write_batch) \
    .outputMode("update") \
    .option("checkpointLocation", "s3a://checkpoints/silver") \
    .start()

spark.streams.awaitAnyTermination()