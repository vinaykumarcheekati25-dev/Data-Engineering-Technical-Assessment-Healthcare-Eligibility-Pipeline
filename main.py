import json
from pyspark.sql import SparkSession
import pyspark.sql.functions as F

def normalize_data(spark, source_conf):
    raw = spark.read.option("header", "true") \
        .option("inferSchema", "true") \
        .option("sep", source_conf["separator"]) \
        .csv(source_conf["file"])

    mapped = raw.select([F.col(c).alias(t) for c, t in source_conf["columns"].items()])

    normalized = mapped.withColumn("first_name", F.initcap(F.col("first_name"))) \
        .withColumn("last_name", F.initcap(F.col("last_name"))) \
        .withColumn("email", F.lower(F.col("email"))) \
        .withColumn("partner_code", F.lit(source_conf["provider_id"]))

    date_formats = ["MM/dd/yyyy", "yyyy-MM-dd"]
    normalized = normalized.withColumn("dob", F.coalesce(*[F.to_date("dob", fmt) for fmt in date_formats]))

    digits = F.regexp_replace("phone", "\\D", "")
    normalized = normalized.withColumn("phone", F.format_string("%s-%s-%s", 
                                       F.substring(digits, 1, 3), 
                                       F.substring(digits, 4, 3), 
                                       F.substring(digits, 7, 4)))

    return normalized.select("external_id", "first_name", "last_name", "dob", "email", "phone", "partner_code")

if __name__ == "__main__":
    spark = SparkSession.builder.appName("PartnerIngestion").getOrCreate()
    
    with open("ingestion_config.json", "r") as f:
        config = json.load(f)

    datasets = []
    for key, settings in config["sources"].items():
        datasets.append(normalize_data(spark, settings))

    if datasets:
        final_output = datasets[0]
        for df in datasets[1:]:
            final_output = final_output.unionByName(df)
        
        final_output.show(truncate=False)