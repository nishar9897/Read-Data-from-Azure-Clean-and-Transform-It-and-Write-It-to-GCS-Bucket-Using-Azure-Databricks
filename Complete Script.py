# Databricks notebook source
spark.conf.set(
    "fs.azure.account.key.populationdatapractices.blob.core.windows.net",
    "N5beR00Q9Rp/WnWKi4Ya+ige9gNHvhtkWnFolkEngq+HJoq/BZMf5r0o6IFWKNhtyTOdZkwmUAoL+AStW2WgYA=="
)


# COMMAND ----------

csv_path = "wasbs://populationdata@populationdatapractices.blob.core.windows.net/population_by_age.tsv.txt"

# Read as TSV
df = spark.read.option("header", True).option("delimiter", "\t").csv(csv_path)

# Display the data
df.show()

# COMMAND ----------

from pyspark.sql.functions import regexp_replace, col, length
from pyspark.sql.types import DecimalType

# Clean column names
for col_name in df.columns:
    if col_name.strip().isdigit():
        df = df.withColumnRenamed(col_name, f"YEAR_{col_name.strip()}")

df = df.withColumnRenamed(df.columns[0], "Geo_Time")

# Extract age_group and country_code
split_df = df.withColumn("age_group", regexp_replace(col("Geo_Time"), "^PC_", "")) \
             .withColumn("age_group", regexp_replace(col("age_group"), ",.*", "")) \
             .withColumn("country_code", regexp_replace(col("Geo_Time"), ".*?,", ""))


# COMMAND ----------

# Rename YEAR_2019 column and select relevant fields
df_2019 = split_df.withColumnRenamed("YEAR_2019", "percentage_2019") \
                  .select("country_code", "age_group", "percentage_2019")

# Clean and convert percentage values
from pyspark.sql.types import DecimalType
from pyspark.sql.functions import regexp_replace, col, length

df_2019_cleaned = df_2019.filter(length("country_code") == 2) \
    .withColumn("percentage_2019", regexp_replace("percentage_2019", "[^0-9.]", "")) \
    .withColumn("percentage_2019", col("percentage_2019").cast(DecimalType(4,2)))

# Show cleaned data
df_2019_cleaned.show()

# Pivot age_group into columns
pivot_df = df_2019_cleaned.groupBy("country_code") \
    .pivot("age_group") \
    .agg({"percentage_2019": "first"})

# Show final result
pivot_df.show()


# COMMAND ----------

# MAGIC %md
# MAGIC ### Writing to GCS Bucket

# COMMAND ----------

service_account_keyfile = "/dbfs/FileStore/tables/gcs-key.json"

spark.conf.set("spark.hadoop.google.cloud.auth.service.account.enable", "true")
spark.conf.set("spark.hadoop.google.cloud.auth.service.account.json.keyfile", service_account_keyfile)


# COMMAND ----------

pivot_df.write \
    .mode("overwrite") \
    .option("header", True) \
    .csv("gs://pivoted-population-data/output/")

# COMMAND ----------

service_account_keyfile = "/dbfs/FileStore/tables/gcs-key.json"

spark.conf.set("spark.hadoop.fs.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem")
spark.conf.set("spark.hadoop.fs.AbstractFileSystem.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS")
spark.conf.set("spark.hadoop.google.cloud.auth.service.account.enable", "true")
spark.conf.set("spark.hadoop.fs.gs.auth.service.account.json.keyfile", service_account_keyfile)


# COMMAND ----------

# MAGIC %fs ls /FileStore/tables/
# MAGIC

# COMMAND ----------

# Set Spark configs for GCS access using service account key
spark.conf.set("spark.hadoop.fs.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem")
spark.conf.set("spark.hadoop.fs.AbstractFileSystem.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS")
spark.conf.set("spark.hadoop.google.cloud.auth.service.account.enable", "true")
spark.conf.set("google.cloud.auth.service.account.json.keyfile", "/dbfs/FileStore/tables/gcs_key.json")

# Now write to GCS
pivot_df.write \
    .mode("overwrite") \
    .option("header", True) \
    .csv("gs://pivoted-population-data/output/")
