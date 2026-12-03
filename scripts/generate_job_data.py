"""
Job Market Synthetic Data Generator for Big Data & Techniques Data Warehousing Project
Generates realistic, semi-structured, dirty job posting data mimicking LinkedIn, Indeed, and Glassdoor.
Produces both CSV and JSON formats for batch ingestion testing in Spark & Scala.
"""

import os
import random
import csv
import json
from datetime import datetime, timedelta

def generate_job_market_data(num_records=12000, output_dir="data"):
    os.makedirs(output_dir, exist_ok=True)
    random.seed(42)

    job_roles = [
        # Big Data & Data Engineering
        ("Big Data Engineer", "Data Engineering", "Mid-Senior", 3, 6),
        ("Senior Spark & Scala Engineer", "Data Engineering", "Senior", 5, 9),
        ("Lead Data Architect", "Data Engineering", "Lead / Principal", 8, 14),
        ("Junior Data Engineer", "Data Engineering", "Entry", 0, 2),
        ("Data Pipeline Engineer", "Data Engineering", "Mid-Senior", 2, 5),
        ("Streaming Systems Engineer", "Data Engineering", "Senior", 4, 8),
        # Data Science & AI/ML
        ("Data Scientist", "Data Science", "Mid-Senior", 2, 5),
        ("Senior Machine Learning Engineer", "Data Science", "Senior", 5, 9),
        ("AI Research Scientist", "Data Science", "Senior", 4, 8),
        ("MLOps Engineer", "Data Science", "Mid-Senior", 3, 6),
        ("Junior Data Analyst", "Data Analytics", "Entry", 0, 2),
        ("Senior Business Intelligence Analyst", "Data Analytics", "Senior", 4, 7),
        # Software Engineering
        ("Backend Scala Developer", "Software Engineering", "Mid-Senior", 3, 6),
        ("Full Stack Software Engineer", "Software Engineering", "Mid-Senior", 2, 5),
        ("Senior Distributed Systems Engineer", "Software Engineering", "Senior", 5, 10),
        ("Cloud Platform Engineer", "Cloud & DevOps", "Mid-Senior", 3, 6),
        ("DevOps / SRE Engineer", "Cloud & DevOps", "Senior", 4, 8),
        ("Cybersecurity Data Analyst", "Security", "Mid-Senior", 2, 5)
    ]

    companies_data = [
        ("Databricks", "Cloud & AI Software", "5000+ employees", 4.6),
        ("Snowflake Computing", "Cloud & AI Software", "1001-5000 employees", 4.5),
        ("Amazon Web Services", "Cloud Infrastructure", "5000+ employees", 4.1),
        ("Google Cloud", "Technology", "5000+ employees", 4.4),
        ("Microsoft", "Technology", "5000+ employees", 4.3),
        ("Stripe", "Fintech", "5000+ employees", 4.2),
        ("Netflix", "Media & Entertainment", "5000+ employees", 4.3),
        ("Uber Technologies", "Transportation & Tech", "5000+ employees", 4.0),
        ("Spotify", "Media & Entertainment", "1001-5000 employees", 4.4),
        ("Coinbase", "Fintech / Crypto", "1001-5000 employees", 3.8),
        ("Palantir Technologies", "Enterprise Analytics", "1001-5000 employees", 3.9),
        ("Airbnb", "Hospitality & Tech", "5000+ employees", 4.2),
        ("Confluent", "Enterprise Software", "1001-5000 employees", 4.3),
        ("JPMorgan Chase", "Banking & Financial Services", "5000+ employees", 3.9),
        ("Morgan Stanley", "Banking & Financial Services", "5000+ employees", 4.0),
        ("CVS Health", "Healthcare & Analytics", "5000+ employees", 3.5),
        ("Moderna", "Biotech & Pharma", "1001-5000 employees", 4.1),
        ("Target", "Retail & Supply Chain", "5000+ employees", 3.7),
        ("Walmart Global Tech", "Retail & E-commerce", "5000+ employees", 3.8),
        ("Shopify", "E-commerce Tech", "5000+ employees", 4.2),
        ("DataDog", "Monitoring & Cloud", "1001-5000 employees", 4.4),
        ("HashiCorp", "Cloud Infrastructure", "1001-5000 employees", 4.1),
        ("Scale AI", "AI & Machine Learning", "501-1000 employees", 4.3),
        ("Anthropic", "AI Research", "201-500 employees", 4.8),
        ("OpenAI", "AI Research", "501-1000 employees", 4.7),
        ("NovoTech Solutions", "Consulting & Services", "51-200 employees", 3.6),
        ("FinVanguard Analytics", "Fintech Startup", "51-200 employees", 4.0),
        ("Nexis Health AI", "Healthcare Tech", "51-200 employees", 4.1),
        ("Apex Systems", "IT Services", "5000+ employees", 3.7),
        ("Cognizant", "IT Consulting", "5000+ employees", 3.6)
    ]

    locations = [
        ("San Francisco, CA, USA", "San Francisco", "California", "USA", "North America", False),
        ("San Jose, CA, USA", "San Jose", "California", "USA", "North America", False),
        ("New York, NY, USA", "New York", "New York", "USA", "North America", False),
        ("Austin, TX, USA", "Austin", "Texas", "USA", "North America", False),
        ("Seattle, WA, USA", "Seattle", "Washington", "USA", "North America", False),
        ("Boston, MA, USA", "Boston", "Massachusetts", "USA", "North America", False),
        ("Chicago, IL, USA", "Chicago", "Illinois", "USA", "North America", False),
        ("Toronto, ON, Canada", "Toronto", "Ontario", "Canada", "North America", False),
        ("Vancouver, BC, Canada", "Vancouver", "British Columbia", "Canada", "North America", False),
        ("London, England, UK", "London", "England", "United Kingdom", "Europe", False),
        ("Berlin, Germany", "Berlin", "Berlin", "Germany", "Europe", False),
        ("Dublin, Ireland", "Dublin", "Dublin", "Ireland", "Europe", False),
        ("Bengaluru, KA, India", "Bengaluru", "Karnataka", "India", "Asia-Pacific", False),
        ("Hyderabad, TS, India", "Hyderabad", "Telangana", "India", "Asia-Pacific", False),
        ("Pune, MH, India", "Pune", "Maharashtra", "India", "Asia-Pacific", False),
        ("Singapore", "Singapore", "Central", "Singapore", "Asia-Pacific", False),
        ("Sydney, NSW, Australia", "Sydney", "New South Wales", "Australia", "Asia-Pacific", False),
        ("Remote - US", "Remote", "US-Nationwide", "USA", "Remote", True),
        ("Remote - Global", "Remote", "Global", "Worldwide", "Remote", True),
        ("Remote - Europe", "Remote", "EU-Wide", "European Union", "Remote", True)
    ]

    skills_pool = {
        "Data Engineering": ["Scala", "Apache Spark", "Hadoop", "Kafka", "Airflow", "SQL", "Databricks", "Delta Lake", "AWS", "Snowflake", "Hive", "Python", "dbt", "PostgreSQL", "Flink", "NoSQL"],
        "Data Science": ["Python", "Machine Learning", "PySpark", "TensorFlow", "PyTorch", "SQL", "Scikit-Learn", "Deep Learning", "Pandas", "R", "MLflow", "AWS SageMaker", "Docker"],
        "Data Analytics": ["SQL", "PowerBI", "Tableau", "Excel", "Python", "Snowflake", "Statistics", "Google BigQuery", "Looker", "Data Modeling"],
        "Software Engineering": ["Scala", "Java", "Akka", "Microservices", "Docker", "Kubernetes", "Kafka", "PostgreSQL", "Git", "REST APIs", "AWS", "CI/CD", "Redis", "Distributed Systems"],
        "Cloud & DevOps": ["AWS", "Azure", "GCP", "Kubernetes", "Docker", "Terraform", "Linux", "CI/CD", "Ansible", "Prometheus", "Kafka", "Bash"],
        "Security": ["Cybersecurity", "SIEM", "Python", "SQL", "Network Security", "Cloud Security", "Splunk", "Linux"]
    }

    workplace_types = ["Remote", "Hybrid", "On-site"]
    employment_types = ["Full-time", "Full-time", "Full-time", "Contract", "Part-time"]

    start_date = datetime(2023, 1, 1)
    end_date = datetime(2024, 12, 31)
    date_range_days = (end_date - start_date).days

    records = []

    for i in range(1, num_records + 1):
        job_id = f"JOB-{100000 + i}"
        role_info = random.choice(job_roles)
        title, role_category, exp_level, min_y, max_y = role_info

        # Add title variance
        title_prefix = random.choice(["", "", "", "Lead ", "Senior ", "Staff ", "Principal "]) if exp_level in ["Senior", "Lead / Principal"] else random.choice(["", "", "Associate "])
        if title_prefix and not title.startswith(("Senior", "Lead", "Junior")):
            title = f"{title_prefix}{title}".strip()

        company, industry, company_size, rating = random.choice(companies_data)
        loc_tuple = random.choice(locations)
        loc_raw, city, state, country, region, is_loc_remote = loc_tuple

        # Workplace type
        if is_loc_remote:
            workplace = "Remote"
        else:
            workplace = random.choice(workplace_types)

        years_exp = random.randint(min_y, max_y)

        # Base salary range by experience & category (annual USD)
        base_salary_map = {
            "Entry": (65000, 95000),
            "Mid-Senior": (105000, 155000),
            "Senior": (150000, 220000),
            "Lead / Principal": (200000, 310000)
        }
        low_bound, high_bound = base_salary_map.get(exp_level, (90000, 140000))

        # Adjust for location
        loc_multiplier = 1.0
        if country == "USA":
            loc_multiplier = 1.15 if city in ["San Francisco", "San Jose", "New York", "Seattle"] else 1.0
        elif country in ["Canada", "United Kingdom", "Germany", "Ireland", "Australia"]:
            loc_multiplier = 0.85
        elif country in ["India"]:
            loc_multiplier = 0.40  # lower USD equivalent for testing salary standardization

        min_sal = int(round(low_bound * loc_multiplier * random.uniform(0.9, 1.1) / 1000) * 1000)
        max_sal = int(round(high_bound * loc_multiplier * random.uniform(0.95, 1.15) / 1000) * 1000)

        # Create messy/dirty raw salary strings like real scraping
        salary_type_case = random.random()
        if salary_type_case < 0.15:
            # Unspecified salary
            salary_raw = random.choice(["Not Disclosed", "Competitive", "N/A", "DOE", "Unspecified", ""])
        elif salary_type_case < 0.25:
            # Hourly format
            hourly_min = round(min_sal / 2080, 2)
            hourly_max = round(max_sal / 2080, 2)
            salary_raw = random.choice([
                f"${hourly_min} - ${hourly_max} / hr",
                f"${hourly_min:.0f}-${hourly_max:.0f}/hour",
                f"${hourly_max:.0f} per hour"
            ])
        elif salary_type_case < 0.40:
            # Short k notation
            salary_raw = random.choice([
                f"${int(min_sal/1000)}k - ${int(max_sal/1000)}k",
                f"${int(min_sal/1000)}K - ${int(max_sal/1000)}K / year",
                f"{int(min_sal/1000)}k-{int(max_sal/1000)}k USD"
            ])
        else:
            # Full standard format with commas
            salary_raw = random.choice([
                f"${min_sal:,} - ${max_sal:,} / year",
                f"${min_sal:,} - ${max_sal:,} a year",
                f"${min_sal:,} - ${max_sal:,}",
                f"USD {min_sal:,} to {max_sal:,} annually"
            ])

        # Skills list
        cat_skills = skills_pool.get(role_category, skills_pool["Data Engineering"])
        other_skills = [s for cat, s_list in skills_pool.items() if cat != role_category for s in s_list]
        selected_skills = random.sample(cat_skills, k=random.randint(3, min(7, len(cat_skills))))
        if random.random() < 0.6:
            selected_skills.extend(random.sample(other_skills, k=random.randint(1, 3)))
        selected_skills = list(set(selected_skills))

        # Join skills with delimiter (some comma, some semicolon to test string split)
        delimiter = "," if random.random() < 0.85 else ";"
        required_skills_str = delimiter.join(selected_skills)

        # Dates
        post_date = start_date + timedelta(days=random.randint(0, date_range_days))
        posted_date_str = post_date.strftime("%Y-%m-%d")

        applicants_cnt = random.randint(3, 450)
        emp_type = random.choice(employment_types)

        # Snippet description
        snippet = (
            f"We are hiring a {title} to join our {industry} engineering organization. "
            f"The candidate must have strong hands-on experience with {', '.join(selected_skills[:3])}. "
            f"Key responsibilities include building scalable data pipelines, optimizing Spark processing, "
            f"and architecting modern data warehouse models."
        )

        record = {
            "job_id": job_id,
            "title": title,
            "role_category": role_category,
            "company": company,
            "industry": industry,
            "company_size": company_size,
            "company_rating": rating,
            "location_raw": loc_raw,
            "workplace_type": workplace,
            "salary_raw": salary_raw,
            "experience_level": exp_level,
            "years_of_experience": years_exp,
            "required_skills": required_skills_str,
            "posted_date": posted_date_str,
            "applicants_count": applicants_cnt,
            "employment_type": emp_type,
            "description_snippet": snippet
        }
        records.append(record)

    # Save to CSV
    csv_file = os.path.join(output_dir, "raw_job_postings.csv")
    fieldnames = list(records[0].keys())
    with open(csv_file, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(records)

    # Save to JSON
    json_file = os.path.join(output_dir, "raw_job_postings.json")
    with open(json_file, "w", encoding="utf-8") as f:
        json.dump(records, f, indent=2)

    print(f"Successfully generated {num_records} job postings:")
    print(f" - CSV: {csv_file} ({os.path.getsize(csv_file) / 1024:.1f} KB)")
    print(f" - JSON: {json_file} ({os.path.getsize(json_file) / 1024:.1f} KB)")

if __name__ == "__main__":
    generate_job_market_data(10000, "data")
