# Normalizing datasets (MIND, Globo, Adressa) with PySpark

This folder contains a PySpark script to normalize datasets found in this workspace into a common Parquet layout.

Quick steps (Windows PowerShell)

1. Create and activate a venv

```powershell
python -m venv .venv
. .venv\\Scripts\\Activate.ps1
```

2. Install dependencies

```powershell
pip install -r requirements.txt
```

3. Run normalizer

```powershell
python .\\scripts\\normalize.py --base-dir "d:/Bigdata_news" --out-dir "d:/Bigdata_news/normalized"
```

What the script does

- Reads MIND `news.tsv` and `behaviors.tsv` (train/dev/test), maps positional columns to named fields and writes Parquet copies in `normalized/MIND/*`.
- Reads Globo `articles_wobody_wourl.parquet` and `behaviors_*.parquet` and writes copies to `normalized/globo`.
- Attempts to read `adressa/adressa.test.negative` as text lines and stores raw lines + token arrays to `normalized/adressa/raw_lines.parquet` for later inspection.

Notes & caveats

- The MIND TSVs can contain embedded newlines/tabs inside fields; the script uses Spark CSV options that handle many common cases, but you may need to pre-clean data if parsing errors occur.
- The script intentionally writes intermediate normalized Parquet files; after inspecting them you can expand transformations (e.g., explode impressions, convert clicked flags to integers, parse timestamps into proper types).
- For large-scale production, run on a Spark cluster (remove master('local[*]') and configure spark-submit).

Next actions (suggested)

- Add specific transformations (explode impressions to one row per impression: user_id,item_id,clicked,timestamp).
- Add unit tests or small sample datasets to validate parsing edge cases.
