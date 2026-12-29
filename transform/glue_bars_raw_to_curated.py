import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "RAW_PATH", "CURATED_PATH"])
glue = GlueContext(SparkContext())
spark = glue.spark_session
spark.conf.set("spark.sql.session.timeZone", "UTC")
job = Job(glue)
job.init(args["JOB_NAME"], args)

raw = spark.read.json(args["RAW_PATH"])
bars = (raw.select("ticker", F.explode("results").alias("r"))
    .select("ticker",
            F.to_date(F.from_unixtime(F.col("r.t") / 1000)).alias("trade_date"),
            F.col("r.o").cast("double").alias("open"),
            F.col("r.h").cast("double").alias("high"),
            F.col("r.l").cast("double").alias("low"),
            F.col("r.c").cast("double").alias("close"),
            F.col("r.v").cast("long").alias("volume"))
    .dropDuplicates(["ticker", "trade_date"])
    .withColumn("year", F.year("trade_date"))
    .withColumn("month", F.month("trade_date")))

(bars.repartition("year", "month")
     .write.mode("overwrite")
     .option("partitionOverwriteMode", "dynamic")
     .partitionBy("year", "month")
     .parquet(args["CURATED_PATH"]))
job.commit()
