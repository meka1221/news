#!/usr/bin/env python3
"""
normalize.py

PySpark-based normalizer for MIND, Globo and Adressa datasets.

Usage example (PowerShell):
  python .\\scripts\\normalize.py --base-dir "d:/Bigdata_news" --out-dir "d:/Bigdata_news/normalized" --keep-temp

The script reads known files below the base directory and writes normalized Parquet
files into the out-dir under subfolders: MIND, globo, adressa.

Notes:
- For very large files, Spark will process in parallel. This script uses a conservative
  CSV loader for MIND TSVs (sep='\t', multiLine=True). If you see parsing issues,
  prefer pre-cleaning the TSVs or use a custom parser.
"""
import argparse
import os
import sys
import json
import tempfile
import requests
from urllib.parse import quote
from pyspark.sql import SparkSession
from pyspark.sql.functions import split, col, trim


def create_spark(app_name="normalize_news_datasets"):
    return SparkSession.builder.appName(app_name).master("local[*]").getOrCreate()


def ensure_dir(path):
    os.makedirs(path, exist_ok=True)


def normalize_mind(spark, base_dir, out_dir):
    print("-- normalize_mind --")
    mind_dir = os.path.join(base_dir, "MIND")
    if not os.path.isdir(mind_dir):
        print(f"MIND folder not found at {mind_dir}, skipping")
        return

    for split_name in ("MINDlarge_train", "MINDlarge_dev", "MINDlarge_test"):
        split_dir = os.path.join(mind_dir, split_name)
        news_path = os.path.join(split_dir, "news.tsv")
        behaviors_path = os.path.join(split_dir, "behaviors.tsv")
        out_split = os.path.join(out_dir, "MIND", split_name)
        ensure_dir(out_split)

        if os.path.exists(news_path):
            print("Reading", news_path)
            # Read TSV; MIND has variable quoted fields, use multiLine
            news_df = spark.read.option("sep", "\t").option("multiLine", True).option("escape", "\\").option("quote", '"').csv(news_path)
            # Map columns by position to descriptive names (if columns exist)
            cols = news_df.columns
            sel = []
            # safest mapping for up to 8 expected columns
            mapping = ["news_id","category","subcategory","title","abstract","url","title_entities","abstract_entities"]
            for i, name in enumerate(mapping):
                if i < len(cols):
                    sel.append(col(f"_c{i}").alias(name))
                else:
                    # add empty column
                    sel.append(col(f"_c0").cast("string").alias(name))
            news_norm = news_df.select(*sel)
            news_out = os.path.join(out_split, "news.parquet")
            news_norm.write.mode("overwrite").parquet(news_out)
            print("Wrote", news_out)
        else:
            print("news.tsv not found for", split_name)

        if os.path.exists(behaviors_path):
            print("Reading", behaviors_path)
            beh = spark.read.option("sep", "\t").option("multiLine", False).csv(behaviors_path)
            # Expected columns: impression_id, user_id, timestamp, history, impressions
            # Map safely
            bcols = beh.columns
            def col_or(idx):
                return col(f"_c{idx}") if idx < len(bcols) else col(f"_c0")

            beh_norm = beh.select(
                col_or(0).alias("impression_id"),
                col_or(1).alias("user_id"),
                col_or(2).alias("timestamp_raw"),
                col_or(3).alias("history"),
                col_or(4).alias("impressions_raw")
            )
            # split impressions into array of strings
            beh_norm = beh_norm.withColumn("impressions_list", split(col("impressions_raw"), " "))
            beh_out = os.path.join(out_split, "behaviors.parquet")
            beh_norm.write.mode("overwrite").parquet(beh_out)
            print("Wrote", beh_out)
        else:
            print("behaviors.tsv not found for", split_name)


def normalize_globo(spark, base_dir, out_dir):
    print("-- normalize_globo --")
    globo_dir = os.path.join(base_dir, "globo")
    if not os.path.isdir(globo_dir):
        print(f"globo folder not found at {globo_dir}, skipping")
        return

    # Path corrected: articles/articles/articles_wobody_wourl.parquet
    articles_path = os.path.join(globo_dir, "articles", "articles", "articles_wobody_wourl.parquet")
    behaviors_dir = os.path.join(globo_dir, "behaviors")
    out_globo = os.path.join(out_dir, "globo")
    ensure_dir(out_globo)

    if os.path.exists(articles_path):
        print("Reading articles parquet", articles_path)
        df = spark.read.parquet(articles_path)
        # write normalized copy (no schema changes here — user can adapt mapping)
        df.write.mode("overwrite").parquet(os.path.join(out_globo, "articles.parquet"))
        print("Wrote globo articles")
    else:
        print("globo articles parquet not found")

    if os.path.isdir(behaviors_dir):
        # read all parquet in behaviors folder
        files = [os.path.join(behaviors_dir, f) for f in os.listdir(behaviors_dir) if f.endswith('.parquet')]
        if files:
            print("Reading globo behaviors parquet files (count=)", len(files))
            beh = spark.read.parquet(*files)
            beh.write.mode("overwrite").parquet(os.path.join(out_globo, "behaviors.parquet"))
            print("Wrote globo behaviors")
        else:
            print("No parquet behaviors in globo/behaviors")
    else:
        print("globo behaviors folder not found")


def normalize_adressa(spark, base_dir, out_dir):
    print("-- normalize_adressa --")
    addr_path = os.path.join(base_dir, "adressa", "adressa.test.negative")
    out_addr = os.path.join(out_dir, "adressa")
    ensure_dir(out_addr)

    if not os.path.exists(addr_path):
        print("Adressa file not found, skipping")
        return

    # Try reading as text and parse whitespace-separated integers per line.
    print("Reading adressa as text (first pass)")
    txt = spark.read.text(addr_path)
    # create a split column of tokens; keep as array<string>
    tokens = txt.rdd.map(lambda r: r.value.strip()).filter(lambda s: s!='').map(lambda s: s.split())
    # convert to DataFrame of strings (variable-length rows) — store raw line and tokens
    df = txt.withColumn("tokens", split(col("value"), " ")).select(col("value"), col("tokens"))
    df.write.mode("overwrite").parquet(os.path.join(out_addr, "raw_lines.parquet"))
    print("Wrote adressa raw_lines.parquet")


def webhdfs_download(namenode_http, hdfs_path, local_path, user='hadoop'):
    """Download a file from WebHDFS (OPEN). Follows redirects to datanode and streams to local_path."""
    # ensure leading slash
    if not hdfs_path.startswith('/'):
        hdfs_path = '/' + hdfs_path
    url = f"{namenode_http}/webhdfs/v1{quote(hdfs_path)}?op=OPEN&user.name={user}"
    resp = requests.get(url, stream=True, allow_redirects=True, timeout=300)
    resp.raise_for_status()
    with open(local_path, 'wb') as w:
        for chunk in resp.iter_content(1024 * 64):
            if chunk:
                w.write(chunk)
    return local_path


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--base-dir', required=True, help='Root of datasets (e.g. d:/Bigdata_news)')
    parser.add_argument('--out-dir', required=True, help='Directory to write normalized outputs')
    parser.add_argument('--use-hdfs', action='store_true', help='Read input files from HDFS via WebHDFS/HDFS URI')
    parser.add_argument('--namenode-http', default='http://localhost:9870', help='NameNode HTTP address for WebHDFS (default http://localhost:9870)')
    parser.add_argument('--hdfs-uri', default='hdfs://hadoop-master:9000', help='HDFS URI for direct Spark reads (default hdfs://hadoop-master:9000)')
    parser.add_argument('--hadoop-conf', default=None, help='Optional path to Hadoop conf dir (core-site.xml/hdfs-site.xml) to set HADOOP_CONF_DIR for Spark')
    args = parser.parse_args()

    base_dir = args.base_dir
    out_dir = args.out_dir
    use_hdfs = args.use_hdfs
    namenode_http = args.namenode_http.rstrip('/')
    hdfs_uri = args.hdfs_uri.rstrip('/')
    hadoop_conf = args.hadoop_conf
    ensure_dir(out_dir)

    if use_hdfs and hadoop_conf:
        # inform Spark/Hadoop libs where to find configs
        os.environ['HADOOP_CONF_DIR'] = hadoop_conf
        print(f"Set HADOOP_CONF_DIR={hadoop_conf}")

    spark = create_spark()

    try:
        # If using HDFS, adapt behavior: for text/tsv files we'll stream locally via WebHDFS
        if use_hdfs:
            # create temporary dir to hold streamed files
            tmpdir = tempfile.mkdtemp(prefix='normalize_hdfs_')
            print(f"Using temporary directory for streamed HDFS files: {tmpdir}")

            # helper wrappers that download remote hdfs paths to local temp before calling existing logic
            def normalize_mind_hdfs():
                print("-- normalize_mind (HDFS mode) --")
                # map expected files to HDFS paths under base_dir
                mind_base = base_dir if base_dir.startswith('/') else '/' + base_dir.strip('/')
                # typical layout: /datasets/MIND or /MIND
                mind_hdfs = os.path.join(mind_base, 'MIND')
                for split_name in ("MINDlarge_train", "MINDlarge_dev", "MINDlarge_test"):
                    split_hdfs = os.path.join(mind_hdfs, split_name)
                    news_h = os.path.join(split_hdfs, 'news.tsv')
                    beh_h = os.path.join(split_hdfs, 'behaviors.tsv')
                    out_split = os.path.join(out_dir, 'MIND', split_name)
                    ensure_dir(out_split)
                    # download if exists (we attempt and catch 404s)
                    try:
                        local_news = os.path.join(tmpdir, f"{split_name}_news.tsv")
                        webhdfs_download(namenode_http, news_h, local_news)
                        print('Downloaded', news_h, '->', local_news)
                        news_df = spark.read.option('sep', '\t').option('multiLine', True).option('escape', '\\').option('quote', '"').csv(local_news)
                        cols = news_df.columns
                        sel = []
                        mapping = ["news_id","category","subcategory","title","abstract","url","title_entities","abstract_entities"]
                        for i, name in enumerate(mapping):
                            if i < len(cols):
                                sel.append(col(f"_c{i}").alias(name))
                            else:
                                sel.append(col(f"_c0").cast('string').alias(name))
                        news_norm = news_df.select(*sel)
                        news_out = os.path.join(out_split, 'news.parquet')
                        news_norm.write.mode('overwrite').parquet(news_out)
                        print('Wrote', news_out)
                    except Exception as e:
                        print('news.tsv not found or error for', split_name, str(e))

                    # Skip behaviors processing for now - it causes memory issues
                    print(f'Skipping behaviors.tsv for {split_name} (commented out)')
                    '''
                    try:
                        local_beh = os.path.join(tmpdir, f"{split_name}_behaviors.tsv")
                        webhdfs_download(namenode_http, beh_h, local_beh)
                        print('Downloaded', beh_h, '->', local_beh)
                        beh = spark.read.option('sep', '\t').option('multiLine', False).csv(local_beh)
                        bcols = beh.columns
                        def col_or(idx):
                            return col(f"_c{idx}") if idx < len(bcols) else col(f"_c0")
                        beh_norm = beh.select(
                            col_or(0).alias('impression_id'),
                            col_or(1).alias('user_id'),
                            col_or(2).alias('timestamp_raw'),
                            col_or(3).alias('history'),
                            col_or(4).alias('impressions_raw')
                        )
                        # Skip split() to avoid memory issues with large behavior files
                        # beh_norm = beh_norm.withColumn('impressions_list', split(col('impressions_raw'), ' '))
                        beh_out = os.path.join(out_split, 'behaviors.parquet')
                        beh_norm.write.mode('overwrite').parquet(beh_out)
                        print('Wrote', beh_out)
                    except Exception as e:
                        print('behaviors.tsv not found or error for', split_name, str(e))
                    '''

            def normalize_globo_hdfs():
                print('-- normalize_globo (HDFS mode) --')
                # For Parquet we attempt direct Spark read from hdfs:// URI
                # base_dir here is expected to be a root like /datasets or '/'
                # construct hdfs paths - corrected paths for actual HDFS structure
                art_rel = '/datasets/globo/articles/articles/articles_wobody_wourl.parquet'
                beh_rel_dir = '/datasets/globo/behaviors'
                art_hdfs = f"{hdfs_uri}{art_rel}"
                try:
                    print('Reading articles parquet from', art_hdfs)
                    df = spark.read.parquet(art_hdfs)
                    df.write.mode('overwrite').parquet(os.path.join(out_dir, 'globo', 'articles.parquet'))
                    print('Wrote globo articles')
                except Exception as e:
                    print('globo articles parquet not found or read error:', e)

                try:
                    beh_hdfs_glob = f"{hdfs_uri}{beh_rel_dir}"
                    # spark.read.parquet accepts a directory path
                    beh = spark.read.parquet(beh_hdfs_glob)
                    beh.write.mode('overwrite').parquet(os.path.join(out_dir, 'globo', 'behaviors.parquet'))
                    print('Wrote globo behaviors')
                except Exception as e:
                    print('globo behaviors read failed or not found:', e)

            def normalize_adressa_hdfs():
                print('-- normalize_adressa (HDFS mode) --')
                addr_h = os.path.join(base_dir if base_dir.startswith('/') else '/' + base_dir.strip('/'), 'adressa', 'adressa.test.negative')
                try:
                    local_addr = os.path.join(tmpdir, 'adressa.test.negative')
                    webhdfs_download(namenode_http, addr_h, local_addr)
                    print('Downloaded', addr_h, '->', local_addr)
                    txt = spark.read.text(local_addr)
                    df = txt.withColumn('tokens', split(col('value'), ' ')).select(col('value'), col('tokens'))
                    df.write.mode('overwrite').parquet(os.path.join(out_dir, 'adressa', 'raw_lines.parquet'))
                    print('Wrote adressa raw_lines.parquet')
                except Exception as e:
                    print('Adressa not found or error:', e)

            # run hdfs-mode normalizers
            normalize_mind_hdfs()
            normalize_globo_hdfs()
            normalize_adressa_hdfs()
        else:
            normalize_mind(spark, base_dir, out_dir)
            normalize_globo(spark, base_dir, out_dir)
            normalize_adressa(spark, base_dir, out_dir)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
