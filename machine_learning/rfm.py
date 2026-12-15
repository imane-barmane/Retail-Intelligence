from pathlib import Path
from pyspark.sql import SparkSession, functions as F

RACINE = Path(__file__).resolve().parent.parent
SORTIE = RACINE / "machine_learning" / "resultats"

spark = SparkSession.builder.appName("RFM").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# Ventes valides avec clients identifiés
df = spark.read.parquet(str(RACINE / "data/processed/rfm_input"))

# Date de référence : lendemain de la dernière transaction
date_ref = df.agg(F.date_add(F.max("transaction_date"), 1)).first()[0]

rfm = (df.groupBy("customer_id")
         .agg(F.datediff(F.lit(date_ref), F.max("transaction_date")).alias("recency"),
              F.countDistinct("invoice").alias("frequency"),
              F.sum(F.col("amount").cast("double")).alias("monetary")))

rfm.describe().show()
print("clients :", rfm.count())

rfm.write.mode("overwrite").parquet(str(SORTIE / "rfm_features"))
spark.stop()