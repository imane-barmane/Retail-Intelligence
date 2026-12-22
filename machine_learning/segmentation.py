from pathlib import Path
from pyspark.sql import SparkSession, functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator

RACINE = Path(__file__).resolve().parent.parent
SORTIE = RACINE / "machine_learning" / "resultats"

spark = SparkSession.builder.appName("Segmentation").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

rfm = spark.read.parquet(str(SORTIE / "rfm_features"))

# Les distributions RFM sont très asymétriques : on applique un log avant la mise à l'échelle
rfm = (rfm.withColumn("log_r", F.log1p("recency"))
          .withColumn("log_f", F.log1p("frequency"))
          .withColumn("log_m", F.log1p("monetary")))

assembler = VectorAssembler(inputCols=["log_r", "log_f", "log_m"], outputCol="brut")
scaler = StandardScaler(inputCol="brut", outputCol="features", withMean=True, withStd=True)
evaluateur = ClusteringEvaluator(featuresCol="features", predictionCol="segment",
                                 metricName="silhouette",
                                 distanceMeasure="squaredEuclidean")

# Comparaison de plusieurs valeurs de K
resultats = []
for k in range(2, 9):
    kmeans = KMeans(k=k, seed=42, featuresCol="features", predictionCol="segment")
    modele = Pipeline(stages=[assembler, scaler, kmeans]).fit(rfm)
    score = evaluateur.evaluate(modele.transform(rfm))
    resultats.append((k, score, modele))
    print(f"K={k}  silhouette={score:.4f}")

K_CHOISI = 4
k_best, score_best, modele_best = next(r for r in resultats if r[0] == K_CHOISI)
print(f"K retenu = {k_best} (silhouette = {score_best:.4f})")

# Prédictions et noms des segments
predictions = modele_best.transform(rfm)
noms = {0: "Nouveaux", 1: "Perdus", 2: "Champions", 3: "A risque"}
mapping = F.create_map([F.lit(x) for kv in noms.items() for x in kv])
predictions = predictions.withColumn("nom_segment", mapping[F.col("segment")])

# Profil moyen de chaque segment
profil = (predictions.groupBy("segment", "nom_segment")
    .agg(F.count("*").alias("nb_clients"),
         F.round(F.avg("recency"), 1).alias("recency_moy"),
         F.round(F.avg("frequency"), 1).alias("frequency_moy"),
         F.round(F.avg("monetary"), 1).alias("monetary_moy"),
         F.round(F.sum("monetary"), 1).alias("monetary_total"))
    .orderBy("segment"))
profil.show()

# Sauvegarde du modèle et des résultats pour le dashboard de Safia
modele_best.write().overwrite().save(str(SORTIE / "modele_kmeans"))
(predictions.select("customer_id", "recency", "frequency", "monetary", "segment", "nom_segment")
    .write.mode("overwrite").parquet(str(SORTIE / "segments_clients")))
profil.write.mode("overwrite").parquet(str(SORTIE / "profil_segments"))

spark.stop()