
# Databricks notebook to read, clean, and pivot TSV data from Azure Blob Storage

# 1. Set Spark config to access Azure Blob securely (replace with secret scope in production)
spark.conf.set(
    "fs.azure.account.key.populationdatapractices.blob.core.windows.net",
    "N5beR00Q9Rp/WnWKi4Ya+ige9gNHvhtkWnFolkEngq+HJoq/BZMf5r0o6IFWKNhtyTOdZkwmUAoL+AStW2WgYA=="
)

# 2. Define TSV file path from Azure Blob Storage
tsv_path = "wasbs://populationdata@populationdatapractices.blob.core.windows.net/population_by_age.tsv.txt"

# 3. Read TSV file using PySpark
df = spark.read.option("header", True).option("delimiter", "\t").csv(tsv_path)

# 4. Rename year columns (e.g., 2019 → YEAR_2019)
for col_name in df.columns:
    if col_name.strip().isdigit():
        df = df.withColumnRenamed(col_name, f"YEAR_{col_name.strip()}")

# 5. Rename first column to 'Geo_Time'
df = df.withColumnRenamed(df.columns[0], "Geo_Time")

# 6. Extract 'age_group' and 'country_code' from 'Geo_Time'
from pyspark.sql.functions import regexp_replace, col, length
from pyspark.sql.types import DecimalType

split_df = df.withColumn("age_group", regexp_replace(col("Geo_Time"), "^PC_", "")) \
             .withColumn("age_group", regexp_replace(col("age_group"), ",.*", "")) \
             .withColumn("country_code", regexp_replace(col("Geo_Time"), ".*?,", ""))

# 7. Rename 'YEAR_2019' to 'percentage_2019'
df_2019 = split_df.withColumnRenamed("YEAR_2019", "percentage_2019") \
                  .select("country_code", "age_group", "percentage_2019")

# 8. Clean 'percentage_2019' values and cast to Decimal
df_2019_cleaned = df_2019.filter(length("country_code") == 2) \
    .withColumn("percentage_2019", regexp_replace("percentage_2019", "[^0-9.]", "")) \
    .withColumn("percentage_2019", col("percentage_2019").cast(DecimalType(4,2)))

# 9. Show cleaned data
df_2019_cleaned.show()

# 10. Pivot age_group into columns per country_code
pivot_df = df_2019_cleaned.groupBy("country_code") \
    .pivot("age_group") \
    .agg({"percentage_2019": "first"})

# 11. Show pivoted result
pivot_df.show()
