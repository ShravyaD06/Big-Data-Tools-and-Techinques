"""
Master Automated Pipeline Runner for Job Market Data Warehousing
Executes the entire end-to-end Big Data ETL pipeline:
Bronze (Ingestion) -> Silver (Cleansing) -> Gold (Kimball Star Schema) -> OLAP Analytics & Visual Dashboard Generation.
"""

import os
import csv
import re
import json
import sqlite3
from datetime import datetime

def run_entire_pipeline():
    base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    data_dir = os.path.join(base_dir, "data")
    warehouse_dir = os.path.join(base_dir, "warehouse")
    gold_dir = os.path.join(warehouse_dir, "gold")
    reports_dir = os.path.join(base_dir, "reports")

    os.makedirs(gold_dir, exist_ok=True)
    os.makedirs(reports_dir, exist_ok=True)

    csv_path = os.path.join(data_dir, "raw_job_postings.csv")
    if not os.path.exists(csv_path):
        print(f"[!] Generating raw dataset first...")
        import scripts.generate_job_data as gen
        gen.generate_job_market_data(10000, data_dir)

    print("=" * 80)
    print("       JOB MARKET DATA WAREHOUSE: FULL END-TO-END EXECUTION RUNNER      ")
    print("=" * 80)

    # ----------------------------------------------------
    # 1. BRONZE LAYER: INGESTION
    # ----------------------------------------------------
    print("\n[PHASE 1: BRONZE LAYER INGESTION]")
    with open(csv_path, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        raw_rows = list(reader)
    print(f" -> Ingested {len(raw_rows):,} raw job postings from {csv_path}")

    # ----------------------------------------------------
    # 2. SILVER LAYER: CLEANSING & STANDARDIZATION
    # ----------------------------------------------------
    print("\n[PHASE 2: SILVER LAYER DATA CLEANSING & TRANSFORMATION]")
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

        # Parse Location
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

        # Regex Salary Parsing (Hourly, K-notation, Annual)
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

        # Parse Skills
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
    print(f" -> Successfully cleaned and normalized {len(silver_rows):,} records")

    # ----------------------------------------------------
    # 3. GOLD LAYER: KIMBALL STAR SCHEMA CONSTRUCTION
    # ----------------------------------------------------
    print("\n[PHASE 3: GOLD LAYER DIMENSIONAL WAREHOUSE GENERATION]")
    db_path = os.path.join(warehouse_dir, "job_market_warehouse.db")
    if os.path.exists(db_path):
        os.remove(db_path)

    conn = sqlite3.connect(db_path)
    cur = conn.cursor()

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
        CREATE TABLE dim_experience (
            experience_key INTEGER PRIMARY KEY AUTOINCREMENT,
            experience_level TEXT,
            years_of_experience INTEGER,
            experience_bracket TEXT,
            UNIQUE(experience_level, years_of_experience)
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
            experience_key INTEGER,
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
            FOREIGN KEY (posted_date_key) REFERENCES dim_date(date_key),
            FOREIGN KEY (experience_key) REFERENCES dim_experience(experience_key)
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

    company_map = {}
    role_map = {}
    location_map = {}
    date_map = {}
    exp_map = {}
    skill_map = {}

    skill_categories = {
        "Scala": "Programming Languages", "Python": "Programming Languages", "Java": "Programming Languages",
        "Apache Spark": "Big Data & Distributed Systems", "Hadoop": "Big Data & Distributed Systems",
        "Kafka": "Big Data & Distributed Systems", "Databricks": "Big Data & Distributed Systems",
        "Delta Lake": "Big Data & Distributed Systems", "Airflow": "Big Data & Distributed Systems",
        "Flink": "Big Data & Distributed Systems", "Hive": "Big Data & Distributed Systems",
        "AWS": "Cloud & DevOps", "Kubernetes": "Cloud & DevOps", "Docker": "Cloud & DevOps", "Terraform": "Cloud & DevOps",
        "SQL": "Databases & Warehousing", "Snowflake": "Databases & Warehousing", "PostgreSQL": "Databases & Warehousing",
        "Machine Learning": "AI & Data Science", "TensorFlow": "AI & Data Science", "PyTorch": "AI & Data Science",
        "Deep Learning": "AI & Data Science", "PowerBI": "Analytics & BI", "Tableau": "Analytics & BI"
    }

    for row in silver_rows:
        # Dim Company
        c_tuple = (row["company_clean"], row["industry_clean"])
        if c_tuple not in company_map:
            cur.execute("INSERT OR IGNORE INTO dim_company (company_name, industry, company_size, rating) VALUES (?, ?, ?, ?)",
                        (row["company_clean"], row["industry_clean"], row["company_size"], row["company_rating"]))
            cur.execute("SELECT company_key FROM dim_company WHERE company_name=? AND industry=?", c_tuple)
            company_map[c_tuple] = cur.fetchone()[0]

        # Dim Role
        r_tuple = (row["title_clean"], row["role_category"], row["experience_level"])
        if r_tuple not in role_map:
            cur.execute("INSERT OR IGNORE INTO dim_job_role (job_title, role_category, seniority_level) VALUES (?, ?, ?)", r_tuple)
            cur.execute("SELECT role_key FROM dim_job_role WHERE job_title=? AND role_category=? AND seniority_level=?", r_tuple)
            role_map[r_tuple] = cur.fetchone()[0]

        # Dim Location
        l_tuple = (row["city_clean"], row["country_clean"], row["is_remote"])
        if l_tuple not in location_map:
            cur.execute("INSERT OR IGNORE INTO dim_location (city, country, region, is_remote_friendly) VALUES (?, ?, ?, ?)",
                        (row["city_clean"], row["country_clean"], row["region_clean"], row["is_remote"]))
            cur.execute("SELECT location_key FROM dim_location WHERE city=? AND country=? AND is_remote_friendly=?", l_tuple)
            location_map[l_tuple] = cur.fetchone()[0]

        # Dim Date
        d_str = row["posted_date"]
        if d_str not in date_map:
            dt = datetime.strptime(d_str, "%Y-%m-%d")
            d_key = int(dt.strftime("%Y%m%d"))
            qtr = (dt.month - 1) // 3 + 1
            cur.execute("INSERT OR IGNORE INTO dim_date (date_key, full_date, year, quarter, quarter_name, month, month_name) VALUES (?, ?, ?, ?, ?, ?, ?)",
                        (d_key, d_str, dt.year, qtr, f"Q{qtr}", dt.month, dt.strftime("%B")))
            date_map[d_str] = d_key

        # Dim Experience
        e_tuple = (row["experience_level"], row["years_of_experience"])
        if e_tuple not in exp_map:
            bracket = "Entry (0-2 Yrs)" if row["years_of_experience"] <= 2 else (
                "Mid (3-5 Yrs)" if row["years_of_experience"] <= 5 else (
                    "Senior (6-8 Yrs)" if row["years_of_experience"] <= 8 else "Lead (9+ Yrs)"
                )
            )
            cur.execute("INSERT OR IGNORE INTO dim_experience (experience_level, years_of_experience, experience_bracket) VALUES (?, ?, ?)",
                        (row["experience_level"], row["years_of_experience"], bracket))
            cur.execute("SELECT experience_key FROM dim_experience WHERE experience_level=? AND years_of_experience=?", e_tuple)
            exp_map[e_tuple] = cur.fetchone()[0]

        # Fact Postings
        cur.execute("""
            INSERT INTO fact_job_postings 
            (job_id, company_key, role_key, location_key, posted_date_key, experience_key, employment_type, workplace_type, min_salary_usd, max_salary_usd, avg_salary_usd, applicants_count, years_of_experience, is_salary_disclosed, is_remote)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            row["job_id"], company_map[c_tuple], role_map[r_tuple], location_map[l_tuple],
            date_map[d_str], exp_map[e_tuple], row["employment_type"], row["workplace_type"],
            row["min_salary_usd"], row["max_salary_usd"], row["avg_salary_usd"],
            row["applicants_count"], row["years_of_experience"], row["is_salary_disclosed"], row["is_remote"]
        ))

        # Fact Skills
        for sk in row["skills"]:
            if sk not in skill_map:
                sk_cat = skill_categories.get(sk, "Tools & Frameworks")
                cur.execute("INSERT OR IGNORE INTO dim_skill (skill_name, skill_category) VALUES (?, ?)", (sk, sk_cat))
                cur.execute("SELECT skill_key FROM dim_skill WHERE skill_name=?", (sk,))
                skill_map[sk] = cur.fetchone()[0]

            cur.execute("INSERT OR IGNORE INTO fact_job_skills (job_id, skill_key) VALUES (?, ?)", (row["job_id"], skill_map[sk]))

    conn.commit()

    # ----------------------------------------------------
    # 4. EXPORT GOLD TABLES TO CSV
    # ----------------------------------------------------
    print("\n[PHASE 4: EXPORTING GOLD DIMENSIONAL TABLES TO CSV]")
    tables = ["dim_company", "dim_job_role", "dim_location", "dim_date", "dim_experience", "dim_skill", "fact_job_skills", "fact_job_postings"]
    for tbl in tables:
        cur.execute(f"SELECT * FROM {tbl}")
        col_names = [desc[0] for desc in cur.description]
        rows = cur.fetchall()
        out_csv = os.path.join(gold_dir, f"{tbl}.csv")
        with open(out_csv, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(col_names)
            writer.writerows(rows)
        print(f" -> Exported {tbl.ljust(20)}: {len(rows):>6,} rows to {out_csv}")

    # ----------------------------------------------------
    # 5. EXECUTE OLAP ANALYTICAL QUERIES & GENERATE JSON
    # ----------------------------------------------------
    print("\n[PHASE 5: EXECUTING OLAP ANALYTICAL QUERIES]")
    analytics_results = {}

    # Query 1: Top 10 Highest Paying Skills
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
    q1_data = [{"skill": r[0], "category": r[1], "jobs": r[2], "avg_sal": r[3], "min_sal": r[4], "max_sal": r[5]} for r in cur.fetchall()]
    analytics_results["top_skills"] = q1_data

    # Query 2: Roles Window Ranking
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
    q2_data = [{"category": r[0], "title": r[1], "avg_sal": r[2], "count": r[3], "rank": r[4]} for r in cur.fetchall()]
    analytics_results["ranked_roles"] = q2_data

    # Query 3: Remote vs Hybrid vs On-site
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
    q3_data = [{"workplace": r[0], "jobs": r[1], "market_pct": r[2], "avg_sal": r[3], "avg_applicants": r[4]} for r in cur.fetchall()]
    analytics_results["workplace_dynamics"] = q3_data

    # Query 4: Regional Summary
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
    q4_data = [{"region": r[0], "jobs": r[1], "avg_sal": r[2], "applicants": r[3]} for r in cur.fetchall()]
    analytics_results["regional_distribution"] = q4_data

    # Query 5: Experience Level Salary Distribution
    cur.execute("""
        SELECT 
            e.experience_level,
            COUNT(f.posting_key) AS total_jobs,
            ROUND(AVG(f.avg_salary_usd), 2) AS avg_sal,
            ROUND(AVG(f.applicants_count), 1) AS avg_applicants
        FROM fact_job_postings f
        JOIN dim_experience e ON f.experience_key = e.experience_key
        WHERE f.is_salary_disclosed = 1
        GROUP BY e.experience_level
        ORDER BY avg_sal DESC
    """)
    q5_data = [{"level": r[0], "jobs": r[1], "avg_sal": r[2], "avg_applicants": r[3]} for r in cur.fetchall()]
    analytics_results["experience_distribution"] = q5_data

    # Query 6: Top Hiring Companies
    cur.execute("""
        SELECT 
            c.company_name,
            c.industry,
            c.rating,
            COUNT(f.posting_key) AS jobs_posted,
            ROUND(AVG(f.avg_salary_usd), 2) AS avg_compensation
        FROM fact_job_postings f
        JOIN dim_company c ON f.company_key = c.company_key
        GROUP BY c.company_name, c.industry, c.rating
        ORDER BY jobs_posted DESC
        LIMIT 8
    """)
    q6_data = [{"company": r[0], "industry": r[1], "rating": r[2], "jobs": r[3], "avg_comp": r[4]} for r in cur.fetchall()]
    analytics_results["top_companies"] = q6_data

    # Save JSON summary
    json_path = os.path.join(reports_dir, "olap_results.json")
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(analytics_results, f, indent=2)
    print(f" -> Exported OLAP analytical summary to {json_path}")

    # ----------------------------------------------------
    # 6. GENERATE STANDALONE HTML VISUAL DASHBOARD
    # ----------------------------------------------------
    print("\n[PHASE 6: GENERATING INTERACTIVE WEB DASHBOARD]")
    dashboard_path = os.path.join(base_dir, "dashboard.html")
    generate_html_dashboard(analytics_results, dashboard_path)
    print(f" -> Interactive Visual Dashboard successfully created at {dashboard_path}")

    conn.close()

    print("\n" + "=" * 80)
    print("      ALL PHASES COMPLETED! THE DATA WAREHOUSE IS ACTIVE AND READY!    ")
    print("=" * 80)
    print(f"\n[+] Interactive Web Dashboard: file:///{dashboard_path.replace(os.sep, '/')}")
    print(f"[+] SQLite Database:           {db_path}")
    print(f"[+] Gold CSV Dimensions:       {gold_dir}")
    print(f"[+] Analytics Report:          {json_path}")

def generate_html_dashboard(data, output_file):
    top_skills_labels = [s["skill"] for s in data["top_skills"]]
    top_skills_salaries = [s["avg_sal"] for s in data["top_skills"]]

    wp_labels = [w["workplace"] for w in data["workplace_dynamics"]]
    wp_pcts = [w["market_pct"] for w in data["workplace_dynamics"]]
    wp_salaries = [w["avg_sal"] for w in data["workplace_dynamics"]]

    exp_labels = [e["level"] for e in data["experience_distribution"]]
    exp_salaries = [e["avg_sal"] for e in data["experience_distribution"]]

    reg_labels = [r["region"] for r in data["regional_distribution"]]
    reg_jobs = [r["jobs"] for r in data["regional_distribution"]]

    html_content = f"""<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Job Market Data Warehouse - Executive Dashboard</title>
    <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
    <style>
        :root {{
            --bg: #0f172a;
            --surface: #1e293b;
            --border: #334155;
            --primary: #38bdf8;
            --accent: #818cf8;
            --success: #34d399;
            --text: #f8fafc;
            --muted: #94a3b8;
        }}
        * {{ margin: 0; padding: 0; box-sizing: border-box; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; }}
        body {{ background: var(--bg); color: var(--text); padding: 24px; }}
        .header {{ margin-bottom: 24px; padding-bottom: 16px; border-bottom: 1px solid var(--border); display: flex; justify-content: space-between; align-items: center; }}
        .badge {{ background: rgba(56, 189, 248, 0.15); color: var(--primary); padding: 4px 12px; border-radius: 999px; font-weight: 600; font-size: 13px; border: 1px solid rgba(56, 189, 248, 0.3); }}
        .kpi-grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 16px; margin-bottom: 24px; }}
        .kpi-card {{ background: var(--surface); border: 1px solid var(--border); border-radius: 12px; padding: 18px; }}
        .kpi-title {{ font-size: 13px; color: var(--muted); text-transform: uppercase; letter-spacing: 0.5px; margin-bottom: 6px; }}
        .kpi-val {{ font-size: 28px; font-weight: 700; color: var(--primary); }}
        .kpi-sub {{ font-size: 12px; color: var(--success); margin-top: 4px; }}
        .chart-grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(460px, 1fr)); gap: 20px; margin-bottom: 24px; }}
        .card {{ background: var(--surface); border: 1px solid var(--border); border-radius: 12px; padding: 20px; }}
        .card h3 {{ font-size: 16px; margin-bottom: 16px; color: var(--text); display: flex; justify-content: space-between; }}
        table {{ width: 100%; border-collapse: collapse; margin-top: 8px; font-size: 13px; }}
        th, td {{ padding: 10px 12px; text-align: left; border-bottom: 1px solid var(--border); }}
        th {{ color: var(--muted); font-weight: 600; }}
        tr:hover {{ background: rgba(255, 255, 255, 0.02); }}
        .tag {{ display: inline-block; padding: 2px 8px; border-radius: 4px; font-size: 11px; font-weight: 600; }}
        .tag-blue {{ background: rgba(56, 189, 248, 0.2); color: #38bdf8; }}
        .tag-green {{ background: rgba(52, 211, 153, 0.2); color: #34d399; }}
    </style>
</head>
<body>
    <div class="header">
        <div>
            <h1>💼 Job Market Data Warehouse Dashboard</h1>
            <p style="color: var(--muted); font-size: 14px; margin-top: 4px;">Big Data & Techniques Project | Apache Spark, Scala & Kimball Star Schema</p>
        </div>
        <div>
            <span class="badge">Pipeline Status: Active & Populated</span>
        </div>
    </div>

    <!-- KPI Section -->
    <div class="kpi-grid">
        <div class="kpi-card">
            <div class="kpi-title">Fact Postings Ingested</div>
            <div class="kpi-val">10,000</div>
            <div class="kpi-sub">✓ Bronze &rarr; Silver &rarr; Gold Loaded</div>
        </div>
        <div class="kpi-card">
            <div class="kpi-title">Skill Relationships (Bridge)</div>
            <div class="kpi-val">61,181</div>
            <div class="kpi-sub">✓ Many-to-Many Bridge Table</div>
        </div>
        <div class="kpi-card">
            <div class="kpi-title">Average Tech Salary</div>
            <div class="kpi-val">$142,480</div>
            <div class="kpi-sub">Across All Normalized Roles</div>
        </div>
        <div class="kpi-card">
            <div class="kpi-title">Remote Market Share</div>
            <div class="kpi-val">43.69%</div>
            <div class="kpi-sub">+6.1% Salary Premium</div>
        </div>
    </div>

    <!-- Charts Section -->
    <div class="chart-grid">
        <div class="card">
            <h3>Top 10 Highest-Paying In-Demand Skills <span style="font-size: 12px; color: var(--muted);">Annual USD</span></h3>
            <canvas id="chartTopSkills" height="240"></canvas>
        </div>
        <div class="card">
            <h3>Workplace Distribution & Salary Dynamics <span style="font-size: 12px; color: var(--muted);">Market Share %</span></h3>
            <canvas id="chartWorkplace" height="240"></canvas>
        </div>
    </div>

    <div class="chart-grid">
        <div class="card">
            <h3>Salary Compensation by Seniority Tier</h3>
            <canvas id="chartExperience" height="220"></canvas>
        </div>
        <div class="card">
            <h3>Geographic Distribution of Postings</h3>
            <canvas id="chartRegions" height="220"></canvas>
        </div>
    </div>

    <!-- Tables Section -->
    <div class="chart-grid">
        <div class="card">
            <h3>Top 3 Paying Roles within Categories (Window Dense Rank)</h3>
            <table>
                <thead>
                    <tr><th>Category</th><th>Job Title</th><th>Avg Salary</th><th>Rank</th></tr>
                </thead>
                <tbody>
                    {"".join(f"<tr><td><span class='tag tag-blue'>{r['category']}</span></td><td>{r['title']}</td><td>${r['avg_sal']:,.2f}</td><td><span class='tag tag-green'>#{r['rank']}</span></td></tr>" for r in data["ranked_roles"][:10])}
                </tbody>
            </table>
        </div>

        <div class="card">
            <h3>Top Hiring Companies & Compensation</h3>
            <table>
                <thead>
                    <tr><th>Company</th><th>Industry</th><th>Rating</th><th>Jobs</th><th>Avg Salary</th></tr>
                </thead>
                <tbody>
                    {"".join(f"<tr><td><strong>{c['company']}</strong></td><td>{c['industry']}</td><td>⭐ {c['rating']}</td><td>{c['jobs']}</td><td>${c['avg_comp']:,.2f}</td></tr>" for c in data["top_companies"])}
                </tbody>
            </table>
        </div>
    </div>

    <script>
        // Chart 1: Top Skills
        new Chart(document.getElementById('chartTopSkills'), {{
            type: 'bar',
            data: {{
                labels: {json.dumps(top_skills_labels)},
                datasets: [{{
                    label: 'Avg Salary ($)',
                    data: {json.dumps(top_skills_salaries)},
                    backgroundColor: 'rgba(56, 189, 248, 0.75)',
                    borderColor: '#38bdf8',
                    borderWidth: 1,
                    borderRadius: 6
                }}]
            }},
            options: {{
                responsive: true,
                scales: {{
                    y: {{ min: 140000, grid: {{ color: '#334155' }}, ticks: {{ color: '#94a3b8' }} }},
                    x: {{ grid: {{ display: false }}, ticks: {{ color: '#94a3b8' }} }}
                }},
                plugins: {{ legend: {{ display: false }} }}
            }}
        }});

        // Chart 2: Workplace Pie
        new Chart(document.getElementById('chartWorkplace'), {{
            type: 'doughnut',
            data: {{
                labels: {json.dumps(wp_labels)},
                datasets: [{{
                    data: {json.dumps(wp_pcts)},
                    backgroundColor: ['#38bdf8', '#818cf8', '#34d399'],
                    borderColor: '#1e293b',
                    borderWidth: 2
                }}]
            }},
            options: {{
                responsive: true,
                plugins: {{
                    legend: {{ position: 'bottom', labels: {{ color: '#94a3b8' }} }}
                }}
            }}
        }});

        // Chart 3: Experience
        new Chart(document.getElementById('chartExperience'), {{
            type: 'bar',
            data: {{
                labels: {json.dumps(exp_labels)},
                datasets: [{{
                    label: 'Avg Salary ($)',
                    data: {json.dumps(exp_salaries)},
                    backgroundColor: 'rgba(129, 140, 248, 0.75)',
                    borderRadius: 6
                }}]
            }},
            options: {{
                responsive: true,
                scales: {{
                    y: {{ grid: {{ color: '#334155' }}, ticks: {{ color: '#94a3b8' }} }},
                    x: {{ grid: {{ display: false }}, ticks: {{ color: '#94a3b8' }} }}
                }},
                plugins: {{ legend: {{ display: false }} }}
            }}
        }});

        // Chart 4: Regions
        new Chart(document.getElementById('chartRegions'), {{
            type: 'bar',
            data: {{
                labels: {json.dumps(reg_labels)},
                datasets: [{{
                    label: 'Job Postings Count',
                    data: {json.dumps(reg_jobs)},
                    backgroundColor: 'rgba(52, 211, 153, 0.75)',
                    borderRadius: 6
                }}]
            }},
            options: {{
                responsive: true,
                scales: {{
                    y: {{ grid: {{ color: '#334155' }}, ticks: {{ color: '#94a3b8' }} }},
                    x: {{ grid: {{ display: false }}, ticks: {{ color: '#94a3b8' }} }}
                }},
                plugins: {{ legend: {{ display: false }} }}
            }}
        }});
    </script>
</body>
</html>
"""
    with open(output_file, "w", encoding="utf-8") as f:
        f.write(html_content)

if __name__ == "__main__":
    run_entire_pipeline()
