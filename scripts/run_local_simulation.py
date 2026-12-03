"""
Local Warehouse Simulator & Query Runner for Job Market Data Warehousing
Emulates the Scala & Spark Bronze -> Silver -> Gold ETL pipeline using Python's standard library and SQLite.
Zero external pip dependencies required - runs out-of-the-box!
"""

import os
import csv
import re
import sqlite3
from datetime import datetime

def run_local_simulation():
    csv_path = os.path.join("data", "raw_job_postings.csv")
    if not os.path.exists(csv_path):
        print(f"Error: {csv_path} not found. Please run scripts/generate_job_data.py first.")
        return

    print("=" * 75)
    print("  LOCAL WAREHOUSE SIMULATOR: JOB MARKET DATA WAREHOUSE (SCALA & SPARK) ")
    print("=" * 75)
    print("\n[STEP 1] Ingesting Bronze Layer from CSV...")

    with open(csv_path, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        raw_rows = list(reader)

    print(f"-> Bronze records loaded: {len(raw_rows):,}")

    print("\n[STEP 2] Transforming & Cleansing Data (Silver Layer)...")
    silver_rows = []
    for r in raw_rows:
        job_id = r["job_id"]
        title_clean = r["title"].strip().title()
        company_clean = r["company"].strip()
        industry_clean = r["industry"].strip() if r["industry"] else "Unspecified"
        rating = float(r["company_rating"]) if r["company_rating"] else 3.8
        workplace = r["workplace_type"].strip()
        is_remote = 1 if "remote" in workplace.lower() or "remote" in r["location_raw"].lower() else 0
        loc_raw = r["location_raw"]

        # Parse location
        loc_tokens = [t.strip() for t in loc_raw.split(",")]
        city_clean = "Remote" if is_remote else loc_tokens[0]
        country_clean = "Other"
        loc_lower = loc_raw.lower()
        if "usa" in loc_lower or "united states" in loc_lower:
            country_clean = "USA"
        elif "india" in loc_lower:
            country_clean = "India"
        elif "uk" in loc_lower or "united kingdom" in loc_lower:
            country_clean = "United Kingdom"
        elif "germany" in loc_lower:
            country_clean = "Germany"
        elif "canada" in loc_lower:
            country_clean = "Canada"
        elif is_remote:
            country_clean = "Worldwide"

        if country_clean in ["USA", "Canada"]:
            region_clean = "North America"
        elif country_clean == "India":
            region_clean = "Asia-Pacific"
        elif country_clean in ["United Kingdom", "Germany"]:
            region_clean = "Europe"
        elif is_remote:
            region_clean = "Global Remote"
        else:
            region_clean = "International"

        # Salary parsing
        sal_raw = r["salary_raw"]
        is_hourly = "/ hr" in sal_raw.lower() or "hour" in sal_raw.lower()
        is_k = "k" in sal_raw.lower()
        nums = re.findall(r"[\d.]+", sal_raw.replace(",", ""))

        min_sal, max_sal, avg_sal = None, None, None
        if nums:
            try:
                raw_min = float(nums[0])
                raw_max = float(nums[1]) if len(nums) > 1 else raw_min
                if is_hourly:
                    min_sal = round(raw_min * 2080, 2)
                    max_sal = round(raw_max * 2080, 2)
                elif is_k and raw_min < 1000:
                    min_sal = round(raw_min * 1000, 2)
                    max_sal = round(raw_max * 1000, 2)
                else:
                    min_sal = raw_min
                    max_sal = raw_max
                avg_sal = round((min_sal + max_sal) / 2.0, 2)
            except Exception:
                pass

        # Skills
        raw_skills = r["required_skills"].replace(";", ",")
        skills_list = [s.strip() for s in raw_skills.split(",") if s.strip()]

        silver_rows.append({
            "job_id": job_id,
            "title_clean": title_clean,
            "role_category": r["role_category"],
            "company_clean": company_clean,
            "industry_clean": industry_clean,
            "company_size": r["company_size"],
            "company_rating": rating,
            "city_clean": city_clean,
            "country_clean": country_clean,
            "region_clean": region_clean,
            "workplace_type": "Remote" if is_remote else workplace,
            "is_remote": is_remote,
            "min_salary_usd": min_sal,
            "max_salary_usd": max_sal,
            "avg_salary_usd": avg_sal,
            "is_salary_disclosed": 1 if avg_sal else 0,
            "experience_level": r["experience_level"],
            "years_of_experience": int(r["years_of_experience"]),
            "posted_date": r["posted_date"],
            "applicants_count": int(r["applicants_count"]),
            "employment_type": r["employment_type"],
            "skills": skills_list
        })

    print(f"-> Silver records cleaned: {len(silver_rows):,}")

    # Build SQLite In-Memory Gold Warehouse
    print("\n[STEP 3] Loading Gold Kimball Star Schema into SQLite Warehouse Engine...")
    conn = sqlite3.connect(":memory:")
    cur = conn.cursor()

    # Create Dimension and Fact Tables
    cur.execute("""
        CREATE TABLE dim_company (
            company_key INTEGER PRIMARY KEY AUTOINCREMENT,
            company_name TEXT,
            industry TEXT,
            company_size TEXT,
            rating REAL,
            UNIQUE(company_name, industry)
        )
    """)

    cur.execute("""
        CREATE TABLE dim_job_role (
            role_key INTEGER PRIMARY KEY AUTOINCREMENT,
            job_title TEXT,
            role_category TEXT,
            seniority_level TEXT,
            UNIQUE(job_title, role_category, seniority_level)
        )
    """)

    cur.execute("""
        CREATE TABLE dim_location (
            location_key INTEGER PRIMARY KEY AUTOINCREMENT,
            city TEXT,
            country TEXT,
            region TEXT,
            is_remote_friendly INTEGER,
            UNIQUE(city, country, is_remote_friendly)
        )
    """)

    cur.execute("""
        CREATE TABLE dim_date (
            date_key INTEGER PRIMARY KEY,
            full_date TEXT,
            year INTEGER,
            quarter INTEGER,
            quarter_name TEXT,
            month INTEGER,
            month_name TEXT
        )
    """)

    cur.execute("""
        CREATE TABLE dim_skill (
            skill_key INTEGER PRIMARY KEY AUTOINCREMENT,
            skill_name TEXT UNIQUE,
            skill_category TEXT
        )
    """)

    cur.execute("""
        CREATE TABLE fact_job_postings (
            posting_key INTEGER PRIMARY KEY AUTOINCREMENT,
            job_id TEXT UNIQUE,
            company_key INTEGER,
            role_key INTEGER,
            location_key INTEGER,
            posted_date_key INTEGER,
            employment_type TEXT,
            workplace_type TEXT,
            min_salary_usd REAL,
            max_salary_usd REAL,
            avg_salary_usd REAL,
            applicants_count INTEGER,
            years_of_experience INTEGER,
            is_salary_disclosed INTEGER,
            is_remote INTEGER,
            FOREIGN KEY (company_key) REFERENCES dim_company(company_key),
            FOREIGN KEY (role_key) REFERENCES dim_job_role(role_key),
            FOREIGN KEY (location_key) REFERENCES dim_location(location_key),
            FOREIGN KEY (posted_date_key) REFERENCES dim_date(date_key)
        )
    """)

    cur.execute("""
        CREATE TABLE fact_job_skills (
            job_id TEXT,
            skill_key INTEGER,
            PRIMARY KEY (job_id, skill_key),
            FOREIGN KEY (skill_key) REFERENCES dim_skill(skill_key)
        )
    """)

    # Populate Dimensions & Fact
    company_map = {}
    role_map = {}
    location_map = {}
    date_map = {}
    skill_map = {}

    skill_categories = {
        "Scala": "Programming Languages", "Python": "Programming Languages", "Java": "Programming Languages",
        "Apache Spark": "Big Data & Distributed Systems", "Hadoop": "Big Data & Distributed Systems",
        "Kafka": "Big Data & Distributed Systems", "Databricks": "Big Data & Distributed Systems",
        "Delta Lake": "Big Data & Distributed Systems", "AWS": "Cloud & DevOps",
        "Kubernetes": "Cloud & DevOps", "Docker": "Cloud & DevOps", "Terraform": "Cloud & DevOps",
        "SQL": "Databases & Warehousing", "Snowflake": "Databases & Warehousing",
        "Machine Learning": "AI & Data Science", "TensorFlow": "AI & Data Science"
    }

    for row in silver_rows:
        # Company
        c_tuple = (row["company_clean"], row["industry_clean"])
        if c_tuple not in company_map:
            cur.execute("INSERT OR IGNORE INTO dim_company (company_name, industry, company_size, rating) VALUES (?, ?, ?, ?)",
                        (row["company_clean"], row["industry_clean"], row["company_size"], row["company_rating"]))
            cur.execute("SELECT company_key FROM dim_company WHERE company_name=? AND industry=?", c_tuple)
            company_map[c_tuple] = cur.fetchone()[0]

        # Role
        r_tuple = (row["title_clean"], row["role_category"], row["experience_level"])
        if r_tuple not in role_map:
            cur.execute("INSERT OR IGNORE INTO dim_job_role (job_title, role_category, seniority_level) VALUES (?, ?, ?)", r_tuple)
            cur.execute("SELECT role_key FROM dim_job_role WHERE job_title=? AND role_category=? AND seniority_level=?", r_tuple)
            role_map[r_tuple] = cur.fetchone()[0]

        # Location
        l_tuple = (row["city_clean"], row["country_clean"], row["is_remote"])
        if l_tuple not in location_map:
            cur.execute("INSERT OR IGNORE INTO dim_location (city, country, region, is_remote_friendly) VALUES (?, ?, ?, ?)",
                        (row["city_clean"], row["country_clean"], row["region_clean"], row["is_remote"]))
            cur.execute("SELECT location_key FROM dim_location WHERE city=? AND country=? AND is_remote_friendly=?", l_tuple)
            location_map[l_tuple] = cur.fetchone()[0]

        # Date
        d_str = row["posted_date"]
        if d_str not in date_map:
            dt = datetime.strptime(d_str, "%Y-%m-%d")
            d_key = int(dt.strftime("%Y%m%d"))
            qtr = (dt.month - 1) // 3 + 1
            cur.execute("INSERT OR IGNORE INTO dim_date (date_key, full_date, year, quarter, quarter_name, month, month_name) VALUES (?, ?, ?, ?, ?, ?, ?)",
                        (d_key, d_str, dt.year, qtr, f"Q{qtr}", dt.month, dt.strftime("%B")))
            date_map[d_str] = d_key

        # Fact Postings
        cur.execute("""
            INSERT INTO fact_job_postings 
            (job_id, company_key, role_key, location_key, posted_date_key, employment_type, workplace_type, min_salary_usd, max_salary_usd, avg_salary_usd, applicants_count, years_of_experience, is_salary_disclosed, is_remote)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            row["job_id"], company_map[c_tuple], role_map[r_tuple], location_map[l_tuple],
            date_map[d_str], row["employment_type"], row["workplace_type"],
            row["min_salary_usd"], row["max_salary_usd"], row["avg_salary_usd"],
            row["applicants_count"], row["years_of_experience"], row["is_salary_disclosed"], row["is_remote"]
        ))

        # Skills
        for sk in row["skills"]:
            if sk not in skill_map:
                sk_cat = skill_categories.get(sk, "General Tech & Analytics")
                cur.execute("INSERT OR IGNORE INTO dim_skill (skill_name, skill_category) VALUES (?, ?)", (sk, sk_cat))
                cur.execute("SELECT skill_key FROM dim_skill WHERE skill_name=?", (sk,))
                skill_map[sk] = cur.fetchone()[0]

            cur.execute("INSERT OR IGNORE INTO fact_job_skills (job_id, skill_key) VALUES (?, ?)", (row["job_id"], skill_map[sk]))

    conn.commit()

    print("\n[STEP 4] Gold Dimensional Tables Populated:")
    for tbl in ["dim_company", "dim_job_role", "dim_location", "dim_date", "dim_skill", "fact_job_skills", "fact_job_postings"]:
        cur.execute(f"SELECT COUNT(*) FROM {tbl}")
        print(f" -> {tbl.ljust(20)}: {cur.fetchone()[0]:,} rows")

    # OLAP Queries Demonstration
    print("\n" + "=" * 75)
    print("  OLAP BUSINESS ANALYTICS & INSIGHTS (SPARK SQL QUERY DEMONSTRATION)")
    print("=" * 75)

    print("\n>>> OLAP 1: Top 10 Highest-Paying Skills in the Job Market")
    cur.execute("""
        SELECT 
            s.skill_name,
            s.skill_category,
            COUNT(DISTINCT f.job_id) AS total_jobs,
            ROUND(AVG(f.avg_salary_usd), 2) AS avg_salary_usd,
            ROUND(MIN(f.min_salary_usd), 2) AS min_sal,
            ROUND(MAX(f.max_salary_usd), 2) AS max_sal
        FROM fact_job_postings f
        JOIN fact_job_skills js ON f.job_id = js.job_id
        JOIN dim_skill s ON js.skill_key = s.skill_key
        WHERE f.is_salary_disclosed = 1
        GROUP BY s.skill_name, s.skill_category
        HAVING COUNT(DISTINCT f.job_id) >= 20
        ORDER BY avg_salary_usd DESC
        LIMIT 10
    """)
    print(f"{'Skill Name':<20} | {'Category':<32} | {'Jobs':<6} | {'Avg Salary ($)':<14} | {'Min ($)':<9} | {'Max ($)':<9}")
    print("-" * 105)
    for row in cur.fetchall():
        print(f"{row[0]:<20} | {row[1]:<32} | {row[2]:<6} | ${row[3]:<13,.2f} | ${row[4]:<8,.0f} | ${row[5]:<8,.0f}")

    print("\n>>> OLAP 2: Top 3 Highest Paying Roles within Each Category (Window Dense Rank)")
    cur.execute("""
        WITH CategoryRank AS (
            SELECT 
                r.role_category,
                r.job_title,
                ROUND(AVG(f.avg_salary_usd), 2) AS avg_salary,
                COUNT(f.posting_key) AS postings_count,
                DENSE_RANK() OVER (PARTITION BY r.role_category ORDER BY AVG(f.avg_salary_usd) DESC) as rnk
            FROM fact_job_postings f
            JOIN dim_job_role r ON f.role_key = r.role_key
            WHERE f.is_salary_disclosed = 1
            GROUP BY r.role_category, r.job_title
        )
        SELECT role_category, job_title, avg_salary, postings_count, rnk
        FROM CategoryRank
        WHERE rnk <= 3
        ORDER BY role_category, rnk
    """)
    print(f"{'Role Category':<22} | {'Job Title':<34} | {'Avg Salary ($)':<14} | {'Count':<5} | {'Rank'}")
    print("-" * 90)
    for row in cur.fetchall():
        print(f"{row[0]:<22} | {row[1]:<34} | ${row[2]:<13,.2f} | {row[3]:<5} | #{row[4]}")

    print("\n>>> OLAP 3: Remote vs Hybrid vs On-site Market Share & Compensation Dynamics")
    cur.execute("""
        SELECT 
            f.workplace_type,
            COUNT(f.posting_key) AS total_jobs,
            ROUND(COUNT(f.posting_key) * 100.0 / (SELECT COUNT(*) FROM fact_job_postings), 2) AS market_pct,
            ROUND(AVG(f.avg_salary_usd), 2) AS avg_annual_salary,
            ROUND(AVG(f.applicants_count), 1) AS avg_applicants
        FROM fact_job_postings f
        GROUP BY f.workplace_type
        ORDER BY total_jobs DESC
    """)
    print(f"{'Workplace Type':<16} | {'Total Postings':<15} | {'Market Share %':<15} | {'Avg Salary ($)':<15} | {'Avg Applicants'}")
    print("-" * 85)
    for row in cur.fetchall():
        print(f"{row[0]:<16} | {row[1]:<15,} | {row[2]:<14.2f}% | ${row[3]:<14,.2f} | {row[4]}")

    print("\n>>> OLAP 4: Regional Distribution & Salary Aggregations (Rollup Equivalent)")
    cur.execute("""
        SELECT 
            l.region,
            COUNT(f.posting_key) AS total_jobs,
            ROUND(AVG(f.avg_salary_usd), 2) AS avg_salary,
            SUM(f.applicants_count) AS total_applicants
        FROM fact_job_postings f
        JOIN dim_location l ON f.location_key = l.location_key
        GROUP BY l.region
        ORDER BY total_jobs DESC
    """)
    print(f"{'Region':<20} | {'Total Jobs':<12} | {'Avg Salary ($)':<15} | {'Total Applicants'}")
    print("-" * 70)
    for row in cur.fetchall():
        print(f"{row[0]:<20} | {row[1]:<12,} | ${row[2]:<14,.2f} | {row[3]:,}")

    conn.close()
    print("\n" + "=" * 75)
    print("  SIMULATION EXECUTED SUCCESSFULLY! READY FOR DATABRICKS DEPLOYMENT. ")
    print("=" * 75)

if __name__ == "__main__":
    run_local_simulation()
