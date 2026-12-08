import os
import sys

# Utiliser le même interpréteur Python pour Spark
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession

# Créer une session Spark en local avec 2 threads
spark = SparkSession.builder \
    .appName("RetailIntelligence") \
    .master("local[2]") \
    .getOrCreate()

# Réduire le nombre de partitions
spark.conf.set("spark.sql.shuffle.partitions", "50")

# Afficher la version de Spark
print("Version Spark :", spark.version)

# Créer un DataFrame de test
data = [
    ("Produit A", 10, 25.0),
    ("Produit B", 5, 40.0),
    ("Produit C", 8, 15.0)
]

df = spark.createDataFrame(
    data, ["produit", "quantite", "prix"]
)

# Afficher le DataFrame
df.show()

# Fermer la session Spark
spark.stop()