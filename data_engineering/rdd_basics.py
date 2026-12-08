"""Étudie la création et le partitionnement des RDDs Online Retail II."""

import json
import os
import sys
from collections import deque
from itertools import islice
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "data" / "raw" / "online_retail_II.csv"
REPORT = ROOT / "results" / "rdd_basics_report.json"
EXPECTED_COUNT = 1_067_371
SAMPLE_SIZE = 20
PREVIEW_SIZE = 3

# Conserve les identifiants textuels et calcule les montants en décimal.
SCHEMA = StructType([
    StructField("Invoice", StringType()),
    StructField("StockCode", StringType()),
    StructField("Description", StringType()),
    StructField("Quantity", IntegerType()),
    StructField("InvoiceDate", StringType()),
    StructField("Price", DecimalType(30, 15)),
    StructField("Customer ID", StringType()),
    StructField("Country", StringType()),
])


def study_partitions(sc, sample):
    """Compare les mêmes transactions avec trois découpages."""
    comparison = {}
    for slices in (2, 4, 8):
        small_rdd = sc.parallelize(sample, numSlices=slices)
        partition_count = small_rdd.getNumPartitions()
        # glom() est réservé à l'échantillon borné.
        groups = small_rdd.glom().take(partition_count)
        comparison[str(slices)] = {
            "nombre_partitions": partition_count,
            "tailles": [len(group) for group in groups],
            "factures_par_partition": [
                [row["Invoice"] for row in group] for group in groups
            ],
        }
    return comparison


def take_preview(rdd, size):
    """Prélève un aperçu borné en lisant jusqu'au bout les partitions visitées."""
    def preview_partition(rows):
        preview = list(islice(rows, size))
        # Sous Windows, fermer le flux trop tôt peut réinitialiser la connexion.
        deque(rows, maxlen=0)
        return iter(preview)

    return rdd.mapPartitions(preview_partition).take(size)


def analyze(spark):
    sc = spark.sparkContext
    raw = sc.textFile(SOURCE.as_uri())
    raw_preview = take_preview(raw, PREVIEW_SIZE)
    print("Aperçu des lignes physiques :", raw_preview)

    # Le lecteur CSV gère les champs cités et les retours à la ligne internes.
    transactions = (
        spark.read.schema(SCHEMA)
        .option("header", True)
        .option("multiLine", True)
        .option("escape", '"')
        .option("enforceSchema", False)
        .option("mode", "FAILFAST")
        .csv(SOURCE.as_uri())
        .rdd
    )
    count = transactions.count()
    print(f"Transactions lues : {count}")
    if count != EXPECTED_COUNT:
        raise ValueError(f"{count} transactions lues, {EXPECTED_COUNT} attendues.")

    comparison = study_partitions(sc, take_preview(transactions, SAMPLE_SIZE))
    for slices, result in comparison.items():
        print(f"{slices} partitions : {result['tailles']}")

    pairs = {
        "pays_quantite": transactions.map(lambda row: (row["Country"], row["Quantity"])),
        "produit_quantite": transactions.map(lambda row: (row["StockCode"], row["Quantity"])),
        "facture_montant": transactions.map(
            lambda row: (row["Invoice"], row["Quantity"] * row["Price"])
        ),
    }
    previews = {name: take_preview(rdd, PREVIEW_SIZE) for name, rdd in pairs.items()}
    for name, preview in previews.items():
        print(f"{name} : {preview}")

    partition_counts = {
        "texte_brut": raw.getNumPartitions(),
        "transactions_csv": transactions.getNumPartitions(),
    }
    print("Partitions du fichier complet :", partition_counts)
    return {
        "spark": {
            "version": spark.version,
            "master": sc.master,
            "sql_shuffle_partitions": int(spark.conf.get("spark.sql.shuffle.partitions")),
        },
        "transactions_attendues": EXPECTED_COUNT,
        "transactions_lues": count,
        "nombre_colonnes": len(SCHEMA),
        "partitions_fichier": partition_counts,
        "echantillon_texte": raw_preview,
        "taille_echantillon_partitionnement": SAMPLE_SIZE,
        "comparaison_num_slices": comparison,
        "echantillons_cle_valeur": previews,
        "observations": [
            (
                "Les 20 transactions sont réparties à parts égales avec 2 et 4 partitions. "
                f"Avec 8 partitions, les tailles observées sont {comparison['8']['tailles']}."
            ),
            (
                "En mode local[2], deux tâches peuvent s'exécuter en parallèle. "
                "Augmenter numSlices augmente le nombre de tâches pour ce même échantillon."
            ),
            (
                f"Le texte brut a {partition_counts['texte_brut']} partitions. "
                f"Le lecteur CSV multiligne produit {partition_counts['transactions_csv']} "
                "partition(s) pour ce fichier unique."
            ),
            (
                "La configuration SQL de 50 partitions concerne les échanges de données "
                "et ne détermine pas le nombre de partitions de lecture ou de parallelize()."
            ),
            (
                "Le montant est calculé par transaction (quantité × prix unitaire). "
                "Les montants sont écrits sous forme de chaînes décimales dans le JSON."
            ),
        ],
    }


def main():
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    spark = (
        SparkSession.builder.appName("RetailIntelligenceRDD")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "50")
        .getOrCreate()
    )
    try:
        results = analyze(spark)
        REPORT.parent.mkdir(parents=True, exist_ok=True)
        REPORT.write_text(
            json.dumps(results, ensure_ascii=False, indent=2, default=str) + "\n",
            encoding="utf-8",
        )
        print(f"Rapport enregistré : {REPORT}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
