#--------------------------
"""
Job Data Pipeline - Adzuna API

This script fetches job postings from the Adzuna API,
stores raw data (Bronze layer),
transforms and cleans it (Silver layer),
and produces analytics-ready data (Gold layer).

Built as a personal practice project to explore:
- API ingestion
- DuckDB as analytical backend
- Medallion architecture
- Lightweight local data pipelines
- The goal is to practice building a structured data pipeline locally without relying on cloud platforms or IDEs
"""
#---------------------------

import os, json, time, re
from datetime import datetime
from typing import List, Dict
import requests
import polars as pl
import duckdb
from pathlib import Path
from dotenv import load_dotenv

# ---------------------------
# Config & Paths
# ---------------------------
BASE = Path(__file__).resolve().parent
BRONZE = BASE / "data" / "bronze"
SILVER = BASE / "data" / "silver"
GOLD   = BASE / "data" / "gold"
for p in (BRONZE, SILVER, GOLD): p.mkdir(parents=True, exist_ok=True)

load_dotenv()
ADZUNA_APP_ID  = os.getenv("ADZUNA_APP_ID")
ADZUNA_APP_KEY = os.getenv("ADZUNA_APP_KEY")

# ---------------------------
# Helpers
# ---------------------------
def write_jsonl(path: Path, rows: List[Dict]):
    with path.open("w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")

def clean_text(x: str | None) -> str | None:
    if not x: return x
    x = re.sub(r"\s+", " ", x).strip()
    return x

# ---------------------------
# Source 1: RemoteOK (no key)
# ---------------------------
def ingest_remoteok(query="data engineer"):
    url = "https://remoteok.com/api"
    r = requests.get(url, timeout=30, headers={"User-Agent":"Mozilla/5.0"})
    r.raise_for_status()
    js = r.json()
    # first element is metadata sometimes; keep dicts that look like jobs
    rows = []
    for j in js:
        if not isinstance(j, dict) or "position" not in j: 
            continue
        title = j.get("position")
        if query.lower() not in (title or "").lower():
            continue
        rows.append({
            "job_id": f"remoteok:{j.get('id')}",
            "source": "remoteok",
            "company": j.get("company"),
            "title": title,
            "location": j.get("location"),
            "remote": True,
            "published_at": j.get("date"),
            "description": clean_text(j.get("description")),
            "salary_min": None,
            "salary_max": None,
            "currency": None,
            "url": j.get("url"),
            "tags": j.get("tags") or []
        })
    ts = int(time.time())
    raw_path = BRONZE / f"remoteok_{ts}.jsonl"
    write_jsonl(raw_path, rows)
    return raw_path

# ---------------------------
# Source 2: Adzuna (optional key)
# ---------------------------
def ingest_adzuna(query="data engineer", country="us", pages=1):
    if not (ADZUNA_APP_ID and ADZUNA_APP_KEY):
        return None  # skip if no keys
    results = []
    for page in range(1, pages+1):
        url = f"https://api.adzuna.com/v1/api/jobs/{country}/search/{page}"
        params = {
            "app_id": ADZUNA_APP_ID,
            "app_key": ADZUNA_APP_KEY,
            "what": query,
            "results_per_page": 50,
            "content-type": "application/json",
        }
        r = requests.get(url, params=params, timeout=30)
        r.raise_for_status()
        payload = r.json().get("results", [])
        for j in payload:
            results.append({
                "job_id": f"adzuna:{j.get('id')}",
                "source": "adzuna",
                "company": (j.get("company") or {}).get("display_name"),
                "title": j.get("title"),
                "location": (j.get("location") or {}).get("display_name"),
                "remote": None,
                "published_at": j.get("created"),
                "description": clean_text(j.get("description")),
                "salary_min": j.get("salary_min"),
                "salary_max": j.get("salary_max"),
                "currency": "USD" if j.get("salary_min") or j.get("salary_max") else None,
                "url": j.get("redirect_url"),
                "tags": []
            })
    ts = int(time.time())
    raw_path = BRONZE / f"adzuna_{ts}.jsonl"
    write_jsonl(raw_path, results)
    return raw_path

# ---------------------------
# Normalize → Silver (Parquet)
# ---------------------------
def bronze_to_silver(jsonl_paths: list[Path]) -> Path:
    cols = [
        ("job_id", pl.Utf8), ("source", pl.Utf8), ("company", pl.Utf8),
        ("title", pl.Utf8), ("location", pl.Utf8), ("remote", pl.Boolean),
        ("published_at", pl.Utf8), ("description", pl.Utf8),
        ("salary_min", pl.Float64), ("salary_max", pl.Float64),
        ("currency", pl.Utf8), ("url", pl.Utf8), ("tags", pl.List(pl.Utf8)),
    ]
    frames = []
    for p in jsonl_paths:
        if not p:
            continue
        pp = Path(p)
        if not pp.exists() or pp.stat().st_size == 0:
            continue
        df = pl.read_ndjson(str(pp))
        # Ensure all columns exist
        for col, dtype in cols:
            if col not in df.columns:
                df = df.with_columns(pl.lit(None, dtype=dtype).alias(col))
        frames.append(df.select([c for c, _ in cols]))

    if frames:
        union = pl.concat(frames, how="diagonal_relaxed")
    else:
        union = pl.DataFrame({c: pl.Series(name=c, values=[], dtype=d) for c, d in cols})

    if union.height == 0:
        # still ensure columns are present with correct dtypes
        union = pl.DataFrame({c: pl.Series(name=c, values=[], dtype=d) for c, d in cols})

    # ---- robust datetime parsing with UTC (handles Z and +HH:MM) ----
    dt_guess = (
        pl.col("published_at")
        .cast(pl.Utf8)
        .str.strip_chars()
        .str.replace_all(r"Z$", "+00:00")
    )
    published_at_dt = pl.coalesce([
        dt_guess.str.to_datetime(format="%Y-%m-%dT%H:%M:%S%z", strict=False, time_zone="UTC"),
        dt_guess.str.to_datetime(format="%Y-%m-%dT%H:%M%z",     strict=False, time_zone="UTC"),
        dt_guess.str.to_datetime(format="%Y-%m-%d %H:%M:%S",    strict=False, time_zone="UTC"),
        dt_guess.str.to_datetime(                               strict=False, time_zone="UTC"),
    ])

    union = union.with_columns([
        published_at_dt.alias("published_at_dt"),
        published_at_dt.dt.strftime("%Y-%m").alias("year_month"),
    ])

    out_path = SILVER / "jobs_all.parquet"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    union.write_parquet(out_path)
    print(f"[silver] wrote: {out_path} rows={union.height}")
    return out_path
# ---------------------------
# Simple Gold aggregates
# ---------------------------
def build_gold(silver_parquet: Path):
    con = duckdb.connect()
    con.execute("""
        CREATE OR REPLACE TABLE jobs_all AS
        SELECT * FROM read_parquet(?)
    """, [str(silver_parquet)])

    # 1) top companies by postings
    top_companies = con.execute("""
        SELECT coalesce(company,'(unknown)') AS company, count(*) AS n
        FROM jobs_all
        GROUP BY 1
        ORDER BY n DESC
        LIMIT 20
    """).df()
    pl.from_pandas(top_companies).write_parquet(GOLD / "top_companies.parquet")

    # 2) monthly trend
    monthly = con.execute("""
        SELECT year_month, count(*) AS postings
        FROM jobs_all
        GROUP BY 1
        ORDER BY year_month
    """).df()
    pl.from_pandas(monthly).write_parquet(GOLD / "monthly_postings.parquet")

    # 3) skill tags (RemoteOK only, but still useful)
    skills = con.execute("""
        SELECT lower(CAST(tag AS VARCHAR)) AS skill, count(*) AS n
        FROM (
            SELECT unnest(tags) AS tag
            FROM jobs_all
            WHERE array_length(tags) > 0
        )
        GROUP BY 1
        ORDER BY n DESC
        LIMIT 50
    """).df()
    pl.from_pandas(skills).write_parquet(GOLD / "top_skills.parquet")
    con.close()

# ---------------------------
# Orchestrate
# ---------------------------
def run_pipeline():
    print("Ingesting RemoteOK…")
    p1 = ingest_remoteok(query="data engineer")
    print("RemoteOK path:", p1, "exists:", bool(p1 and Path(p1).exists()))

    print("Ingesting Adzuna (optional)…")
    p2 = ingest_adzuna(query="data engineer", pages=2)
    print("Adzuna path:", p2, "exists:", bool(p2 and Path(p2).exists()))

    print("Normalizing to Silver…")
    silver = bronze_to_silver([p1, p2])
    print("Silver parquet:", silver, "exists:", bool(silver and Path(silver).exists()))

    print("Building Gold aggregates…")
    build_gold(silver)

    print("Done. Check data/silver and data/gold.")

if __name__ == "__main__":
    run_pipeline()
