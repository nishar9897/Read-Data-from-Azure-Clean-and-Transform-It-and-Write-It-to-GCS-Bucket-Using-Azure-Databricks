
# Read Data from Azure, Clean and Transform It, and Write It to GCS Bucket Using Azure Databricks

## 1. Read Data from Azure Blob Storage

We stored the data file in Azure Blob Storage. Then, we:

- Created an Azure Databricks workspace.
- Attempted to create a cluster.

**Challenges Faced:**

- Cluster creation failed multiple times due to regional unavailability.
- Resolved by changing the Databricks workspace region to a supported one, then successfully created the cluster.

After that, we connected to Azure Blob Storage and read the TSV file into a Spark DataFrame.

---

## 2. Data Cleaning and Transformation

The data was transformed based on the following requirements:

- Filtered the dataset to only include records from the year 2019.
- Removed non-numeric characters from the `percentage_2019` column.
- Ensured only valid 2-letter `country_code` entries were retained.
- Cast `percentage_2019` to a decimal type with 2-digit precision.
- Pivoted the data so that each `country_code` appears in one row, with separate columns for each age group.

---

## 3. Final Output Destination: GCS Bucket

The pivoted data is written to a **Google Cloud Storage (GCS)** bucket.

- This bucket is configured as an **external table** in **BigQuery**.
- **Looker Studio** is connected to BigQuery, so the dashboard updates automatically once new files are written to GCS.

---

## 4. Writing from Azure Databricks to GCS: Key Steps

### Step-by-step Configuration

1. **Create Service Account & Key:**
   - In Google Cloud IAM, create or select a service account.
   - Grant it the necessary roles (e.g., Storage Object Admin, BigQuery Data Editor).
   - Generate a JSON key for the service account.

2. **Upload Key to DBFS:**
   - Upload the JSON key to Databricks File System (e.g., `/dbfs/FileStore/tables/gcs_key.json`).

3. **Set Spark Configs in Databricks Notebook:**
   ```python
   spark.conf.set("spark.hadoop.fs.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem")
   spark.conf.set("spark.hadoop.fs.AbstractFileSystem.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS")
   spark.conf.set("spark.hadoop.google.cloud.auth.service.account.enable", "true")
   spark.conf.set("spark.hadoop.google.cloud.auth.service.account.json.keyfile", "/dbfs/FileStore/tables/gcs_key.json")
   ```

4. **Ensure GCS Access:**
   - Make sure the service account has **Storage Object Admin** permission on the GCS bucket.
   - Make the bucket accessible to the Databricks environment via this service account.

5. **Write to GCS Bucket:**
   ```python
   pivot_df.write \
       .mode("overwrite") \
       .option("header", True) \
       .csv("gs://pivoted-population-data/output/")
   ```

---

## 5. How We Achieved End-to-End Automation from Azure Databricks to Looker Studio

Once the transformed CSV was written to the **GCS bucket**, we ensured that:

1. **The GCS bucket was registered as an external table in BigQuery** using the `CREATE EXTERNAL TABLE` statement, pointing to the `gs://pivoted-population-data/output/` path.
2. This external table setup allowed BigQuery to automatically detect any new or overwritten files in the bucket without requiring manual import or load jobs.
3. **Looker Studio was connected to this external table in BigQuery** as a data source.
4. As a result, **every time new data was written to GCS by Azure Databricks**, the changes were instantly reflected in BigQuery, and subsequently in **Looker Studio dashboards**, enabling real-time visualization without manual intervention.
