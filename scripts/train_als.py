#!/usr/bin/env python3
"""
train_als.py

Train a simple ALS recommendation model using Spark MLlib.

Usage:
  python scripts/train_als.py --interactions-csv /path/to/csv_folder --model-out /path/to/model_dir

The interactions CSV should have columns: user_id,item_id,rating,timestamp
"""
import argparse
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col


def create_spark():
    return SparkSession.builder.appName('train_als').master('local[*]').getOrCreate()


def train(spark, interactions_csv_folder, model_out, rank=64, reg=0.1, maxIter=10):
    # Read CSV (Spark will read folder)
    df = spark.read.option('header', True).csv(interactions_csv_folder)
    df = df.select(col('user_id').cast('int'), col('item_id').cast('int'), col('rating').cast('float'))
    # split
    train, test = df.randomSplit([0.8, 0.2], seed=42)

    from pyspark.ml.recommendation import ALS
    als = ALS(userCol='user_id', itemCol='item_id', ratingCol='rating', rank=rank, regParam=reg, maxIter=maxIter, coldStartStrategy='drop', nonnegative=True)
    model = als.fit(train)

    # Evaluate with RMSE
    from pyspark.ml.evaluation import RegressionEvaluator
    preds = model.transform(test)
    evaluator = RegressionEvaluator(metricName='rmse', labelCol='rating', predictionCol='prediction')
    rmse = evaluator.evaluate(preds)
    print('Test RMSE =', rmse)

    # Save model
    model.write().overwrite().save(model_out)
    print('Model saved to', model_out)

    # produce top 10 recommendations for a small sample of users
    users = df.select('user_id').distinct().limit(10)
    recs = model.recommendForUserSubset(users, 10)
    recs.show(truncate=False)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--interactions-csv', required=True, help='Folder with interactions CSV (Spark CSV output folder)')
    parser.add_argument('--model-out', required=True, help='Path to save ALS model')
    parser.add_argument('--rank', type=int, default=64)
    parser.add_argument('--reg', type=float, default=0.1)
    parser.add_argument('--maxIter', type=int, default=10)
    args = parser.parse_args()

    spark = create_spark()
    try:
        train(spark, args.interactions_csv, args.model_out, rank=args.rank, reg=args.reg, maxIter=args.maxIter)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
