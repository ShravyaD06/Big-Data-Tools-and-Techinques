# Databricks Community Edition - Step-by-Step Execution Guide

This guide walks you through running the **Job Market Data Warehousing Solution (Scala & Spark)** on Databricks Community Edition (100% free, no credit card required).

---

## 1. Sign Up for Free Databricks Community Edition
1. Navigate to: [https://community.cloud.databricks.com/](https://community.cloud.databricks.com/)
2. Fill in your details (Name, University/College email, etc.).
3. When prompted to choose a cloud provider, **scroll down** and click the small link: **"Get started with Community Edition"**.
4. Verify your email address and log in to your workspace.

---

## 2. Create a Free Spark Compute Cluster
1. On the left sidebar, click **Compute**.
2. Click **Create Compute** (or **Create Cluster**).
3. Name your cluster: `BDT-Spark-Cluster`.
4. Databricks Runtime Version: Select **13.3 LTS** or **14.3 LTS** (Scala 2.12 / 2.13, Apache Spark 3.4/3.5).
5. Click **Create Compute**. (It takes 2–3 minutes to initialize).

---

## 3. Import the Master Scala Notebook
1. In the left sidebar, click **Workspace** &rarr; **Users** &rarr; `your_email@domain.com`.
2. Right-click on your user folder (or click the kebab menu `⋮`) and select **Import**.
3. Choose **Import from: File**.
4. Drag and drop the file:
   `c:\Users\shree\Downloads\bdt\databricks\JobMarket_DataWarehouse_Master.scala`
5. Click **Import**.
6. Open the newly imported notebook. In the top-left dropdown, attach it to your running cluster (`BDT-Spark-Cluster`).

---

## 4. Dataset Options (Zero-Setup vs CSV Upload)

### Option A: Automatic Inline Generator (Zero Setup!)
The notebook already has built-in fallback code in Cell 2 (`Data Sourcing & Synthetic Ingestion Fallback`). If no dataset file is found in DBFS, it automatically synthesizes **3,500 realistic job records** directly into `/FileStore/tables/raw_job_postings.csv`.  
**You can literally just click "Run All" and it will work immediately!**

### Option B: Upload the 10,000-Record Generated CSV
If you want to use the full 10,000 records generated on your machine:
1. In Databricks, click **Catalog** (or **Data**) on the left sidebar &rarr; **Create Table** (or **Add Data**).
2. Choose **Upload file**.
3. Upload `c:\Users\shree\Downloads\bdt\data\raw_job_postings.csv`.
4. It will be placed in DBFS at `/FileStore/tables/raw_job_postings.csv`.

---

## 5. Running the Pipeline & Viewing Dashboards
1. Click **Run all** at the top right of the notebook.
2. Watch the pipeline execute sequentially:
   - **Environment config** (Adaptive Query Execution, Shuffle tuning)
   - **Bronze Ingestion** (Schema enforcement, metadata audit)
   - **Silver Cleansing** (Salary normalization to annual USD, location and skills extraction)
   - **Gold Warehouse** (Kimball Star Schema creation, Parquet storage)
   - **OLAP Analytics** (Window ranking, Rollup aggregations, high-paying skills)
   - **Query Execution Plan** (Catalyst optimizer demonstration)
3. **Turn Tables into Charts for Presentations:**
   - Under any `%sql` cell output, click the **`+`** icon next to the "Table" tab and select **Visualization**.
   - Choose **Bar**, **Pie**, or **Scatter Plot**.
   - For Query 1 (Top Skills): Set X-axis = `skill_name`, Y-axis = `average_salary_usd`.
   - Take screenshots for your project presentation slides!

---

## 6. How to Export for Submission
When submitting to your professor or university portal:
1. In the notebook top menu, click **File** &rarr; **Export**.
2. Select **HTML** (creates a fully rendered report with all code outputs and tables visible) or **DBC Archive**.
3. Submit the HTML file alongside your project report.
