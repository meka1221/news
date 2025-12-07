#!/usr/bin/env python3
"""
prepare_training_data.py

Reads normalized outputs (Parquet) and creates a single CSV with columns:
  user_id,item_id,rating,timestamp

Usage:
  python scripts/prepare_training_data.py --normalized-dir /path/to/normalized --out csv_output.csv

It accepts local paths or HDFS paths (hdfs://...) if Spark is configured.
"""
import argparse
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, split, col, lit, current_timestamp, regexp_extract, when
from pyspark.sql.types import StringType


def create_spark():
    return SparkSession.builder.appName('prepare_training_data').master('local[*]').getOrCreate()


def prepare(spark, normalized_dir, out_csv):
    # Expect normalized_dir has subfolders: MIND, globo, adressa
    mind_base = os.path.join(normalized_dir, 'MIND')
    globo_base = os.path.join(normalized_dir, 'globo')
    adressa_base = os.path.join(normalized_dir, 'adressa')

    interactions = None

    # 1) Try MIND behaviors: split impression strings like "N123-1" -> item=N123, label=1
    try:
        mind = spark.read.parquet(os.path.join(mind_base, '*', 'behaviors.parquet'))
        # find likely user column
        user_col = None
        for c in ('user_id', 'userid', '_c1'):
            if c in mind.columns:
                user_col = c
                break
        if user_col is None:
            user_col = mind.columns[1] if len(mind.columns) > 1 else mind.columns[0]

        # impressions column
        imp_col = None
        for c in ('impressions_list', 'impressions_raw', 'impressions'):
            if c in mind.columns:
                imp_col = c
                break

        if imp_col is not None:
            df = mind
            if imp_col.endswith('list'):
                exploded = df.select(col(user_col).alias('user_id'), explode(col(imp_col)).alias('imp'))
            else:
                exploded = df.select(col(user_col).alias('user_id'), explode(split(col(imp_col), ' ')).alias('imp'))

            # parse item id and optional label suffix after '-' (e.g., N123-1)
            parsed = exploded.withColumn('item_raw', regexp_extract(col('imp'), r'([^\\-]+)', 1))
            parsed = parsed.withColumn('label_raw', regexp_extract(col('imp'), r'-(\\d+)$', 1))
            parsed = parsed.withColumn('rating', when(col('label_raw') == '1', lit(1)).otherwise(lit(1)))
            parsed = parsed.withColumn('timestamp', current_timestamp())
            parsed = parsed.select(col('user_id').cast(StringType()), col('item_raw').alias('item_id').cast(StringType()), col('rating'), col('timestamp'))
            interactions = parsed
    except Exception:
        interactions = None

    # 2) Globo parquet behaviors
    try:
        gpath = os.path.join(globo_base, 'behaviors.parquet')
        # allow hdfs path as well
        globo = spark.read.parquet(gpath)
        # heuristics: look for user/item columns
        u = None
        i = None
        t = None
        for c in ('user_id','userid','user'):
            if c in globo.columns:
                u = c; break
        for c in ('item_id','news_id','article_id','item'):
            if c in globo.columns:
                i = c; break
        for c in ('timestamp','ts','time'):
            if c in globo.columns:
                t = c; break
        if u and i:
            gdf = globo.select(col(u).cast(StringType()).alias('user_id'), col(i).cast(StringType()).alias('item_id'))
            if 'rating' in globo.columns:
                gdf = gdf.withColumn('rating', col('rating').cast('int'))
            else:
                gdf = gdf.withColumn('rating', lit(1))
            if t:
                gdf = gdf.withColumn('timestamp', col(t))
            else:
                gdf = gdf.withColumn('timestamp', current_timestamp())
            interactions = gdf if interactions is None else interactions.unionByName(gdf, allowMissingColumns=True)
    except Exception:
        pass

    # 3) Adressa: raw_lines.parquet -> tokens
    try:
        apath = os.path.join(adressa_base, 'raw_lines.parquet')
        addr = spark.read.parquet(apath)
        if 'tokens' in addr.columns:
            addr_expl = addr.select(explode(col('tokens')).alias('item_id'))
            addr_df = addr_expl.withColumn('user_id', lit('adressa_anon')).withColumn('rating', lit(1)).withColumn('timestamp', current_timestamp())
            addr_df = addr_df.select(col('user_id').cast(StringType()), col('item_id').cast(StringType()), col('rating'), col('timestamp'))
            interactions = addr_df if interactions is None else interactions.unionByName(addr_df, allowMissingColumns=True)
    except Exception:
        pass

    if interactions is None:
        print('No interaction data found in normalized directory:', normalized_dir)
        return

    # Ensure columns exist and write CSV
    interactions = interactions.select('user_id', 'item_id', 'rating', 'timestamp')
    # Optionally reindex user/item to integers using StringIndexer
    from pyspark.ml.feature import StringIndexer
    uidx = StringIndexer(inputCol='user_id', outputCol='user_idx', handleInvalid='skip')
    iidx = StringIndexer(inputCol='item_id', outputCol='item_idx', handleInvalid='skip')
    u_model = uidx.fit(interactions)
    interactions = u_model.transform(interactions)
    i_model = iidx.fit(interactions)
    interactions = i_model.transform(interactions)
    # write CSV with mapped ids (as integers)
    out = interactions.select(col('user_idx').cast('long').alias('user_id'), col('item_idx').cast('long').alias('item_id'), col('rating').cast('int'), col('timestamp'))
    out.coalesce(1).write.mode('overwrite').option('header', True).csv(out_csv)
    print('Wrote training CSV to', out_csv)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--normalized-dir', required=True, help='Directory with normalized outputs (local or hdfs path)')
    parser.add_argument('--out', required=True, help='Output CSV folder path (Spark will write CSV folder)')
    args = parser.parse_args()

    spark = create_spark()
    try:
        prepare(spark, args.normalized_dir, args.out)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
