"""Traite le flux JSON avec Spark Structured Streaming et écrit les KPI de chaque lot."""

import argparse
import ctypes
import os
import shutil
import signal
import sys
import threading
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

ROOT = Path(__file__).resolve().parents[1]
sys.path.append(str(ROOT / "data_engineering"))

# Les règles métier restent définies à un seul endroit, dans le prétraitement historique.
from exploration import count_if, present
from preprocessing import add_features, classify, normalize

INPUT = ROOT / "data" / "streaming" / "input"
OUTPUT = ROOT / "data" / "streaming" / "output"
CHECKPOINT = ROOT / "checkpoints" / "streaming"
STOP_DELAY = 15  # Secondes laissées au lot en cours pour se terminer après Ctrl+C.
SCHEMA = StructType([
    StructField("invoice", StringType()),
    StructField("stock_code", StringType()),
    StructField("description", StringType()),
    StructField("quantity", IntegerType()),
    StructField("invoice_date", TimestampType()),
    StructField("unit_price", DecimalType(11, 3)),
    StructField("customer_id", StringType()),
    StructField("country", StringType()),
    # Spark y place le texte des lignes qu'il ne sait pas lire.
    StructField("_corrupt_record", StringType()),
])


class IncoherentState(Exception):
    """La sortie et le checkpoint ne viennent pas de la même exécution."""


def ignore_ctrl_c(ignore):
    """Sous Windows, règle la réaction à Ctrl+C, dont héritent les processus lancés ensuite."""
    if os.name == "nt":
        ctypes.windll.kernel32.SetConsoleCtrlHandler(None, ignore)


def build_spark():
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    # Sans cette protection, Ctrl+C tuerait la JVM avant que Python arrête la requête.
    ignore_ctrl_c(True)
    try:
        spark = (SparkSession.builder.appName("RetailIntelligenceStreaming")
                 .master("local[2]").config("spark.sql.shuffle.partitions", "2")
                 .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    finally:
        ignore_ctrl_c(False)
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def read_events(spark, source):
    """Lit les lots JSON déposés, un seul fichier par micro-lot."""
    # as_posix() et non as_uri() : as_uri() transformerait « = » en « %3D » dans les chemins.
    return (spark.readStream.schema(SCHEMA)
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt_record")
            .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss")
            .option("maxFilesPerTrigger", 1)
            .json(source.as_posix()))


def clean(events):
    """Applique les règles du prétraitement historique aux événements bruts."""
    status = F.when(present(F.col("description")), "original").otherwise("unknown")
    typed = add_features(classify(normalize(events).withColumn("description_status", status)))
    # Une ligne illisible est toujours invalide, même si certains champs ont pu être lus.
    return typed.withColumn(
        "transaction_type",
        F.when(F.col("_corrupt_record").isNotNull(), "invalid").otherwise(F.col("transaction_type")),
    )


def aggregate(rows):
    """Résume un lot en une ligne, avec 0 plutôt que null quand il ne contient aucune vente."""
    kind = F.col("transaction_type")
    sale = kind == "sale"
    refund = kind.isin("cancellation", "return")
    valid_date = F.when(kind != "invalid", F.col("invoice_date"))

    def total(condition, column):
        return F.coalesce(F.sum(F.when(condition, F.col(column))), F.lit(0))

    return rows.agg(
        total(sale, "amount").alias("chiffre_affaires"),
        F.countDistinct(F.when(sale, F.col("invoice"))).alias("nb_transactions"),
        total(sale, "quantity").alias("quantites_vendues"),
        F.count("*").alias("lignes_recues"),
        count_if(sale).alias("lignes_vente"),
        count_if(refund).alias("lignes_retour"),
        count_if(kind.isin("adjustment", "zero_price")).alias("lignes_autres"),
        count_if(kind == "invalid").alias("lignes_invalides"),
        total(refund, "amount").alias("montant_retours"),
        F.min(valid_date).alias("date_min"),
        F.max(valid_date).alias("date_max"),
        F.current_timestamp().alias("traite_le"),
    )


def process_batch(rows, batch_id, output):
    """Calcule et écrit un lot. Rejoué après une panne, il écrase son propre dossier."""
    result = aggregate(rows).coalesce(1).persist()
    try:
        result.write.mode("overwrite").parquet(f"{output.as_posix()}/batches/batch_id={batch_id}")
        kpi = result.first()
    finally:
        result.unpersist()
    print(f"Lot {batch_id} : CA {kpi.chiffre_affaires:.3f} GBP, {kpi.nb_transactions} transactions, "
          f"{kpi.quantites_vendues} unités, {kpi.lignes_recues} lignes "
          f"dont {kpi.lignes_invalides} invalides", flush=True)


def check_state(output, checkpoint):
    """Refuse de démarrer si la sortie et le checkpoint ne se correspondent pas."""
    def numbers(folder):
        return {int(path.name) for path in folder.glob("*") if path.name.isdigit()}

    written = {int(path.parent.name.removeprefix("batch_id="))
               for path in output.glob("batches/batch_id=*/_SUCCESS")}
    planned = numbers(checkpoint / "offsets")
    committed = max(numbers(checkpoint / "commits"), default=-1)
    expected = set(range(committed + 1))
    # Après une panne, un seul lot peut être écrit sans être validé : Spark va le rejouer.
    replayed = expected | ({committed + 1} & planned)
    if written not in (expected, replayed):
        raise IncoherentState(
            f"La sortie contient {len(written)} lot(s), mais le checkpoint en a validé "
            f"{len(expected)} : ils ne viennent pas de la même exécution.\n"
            "Relancer avec --reset pour supprimer les deux et tout retraiter."
        )


def reset(output, checkpoint):
    """Supprime ensemble la sortie et le checkpoint, jamais l'un sans l'autre."""
    for folder in (output, checkpoint):
        if folder.exists():
            shutil.rmtree(folder)


def start_stream(spark, source=INPUT, output=OUTPUT, checkpoint=CHECKPOINT, once=False,
                 trigger_interval=2):
    """Démarre la requête, ou la reprend après le dernier lot validé."""
    check_state(output, checkpoint)
    source.mkdir(parents=True, exist_ok=True)
    trigger = {"availableNow": True} if once else {"processingTime": f"{trigger_interval} seconds"}
    return (clean(read_events(spark, source)).writeStream
            .foreachBatch(lambda rows, batch_id: process_batch(rows, batch_id, output))
            .option("checkpointLocation", checkpoint.as_posix())
            .trigger(**trigger).start())


def follow(query, stop):
    """Suit le flux jusqu'à sa fin ou à l'arrêt demandé, et relève la durée des lots en secondes."""
    durations, deadline = {}, None
    running = True
    while running:
        running = not query.awaitTermination(1)
        for progress in query.recentProgress:
            if progress["numInputRows"]:
                durations[progress["batchId"]] = progress["durationMs"]["triggerExecution"] / 1000
        if running and stop.is_set():
            deadline = deadline or time.monotonic() + STOP_DELAY
            # Le lot en cours se termine avant l'arrêt. Au-delà du délai, il sera rejoué.
            if not query.status["isTriggerActive"] or time.monotonic() > deadline:
                query.stop()
                running = False
    return durations


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true",
                        help="traite les fichiers présents puis s'arrête")
    parser.add_argument("--reset", action="store_true",
                        help="supprime la sortie et le checkpoint avant de commencer")
    parser.add_argument("--trigger-interval", type=float, default=2,
                        help="secondes entre deux déclenchements, sans effet avec --once")
    options = parser.parse_args()
    if options.trigger_interval <= 0:
        parser.error("--trigger-interval doit être positif.")
    if options.reset:
        reset(OUTPUT, CHECKPOINT)
        print("Sortie et checkpoint supprimés.", flush=True)
    try:
        check_state(OUTPUT, CHECKPOINT)
    except IncoherentState as error:
        sys.exit(f"Erreur : {error}")

    spark = build_spark()
    # Ctrl+C lève seulement un drapeau, sans couper un échange en cours avec Spark.
    stop = threading.Event()
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    try:
        query = start_stream(spark, once=options.once,
                             trigger_interval=options.trigger_interval)
        print(f"Flux démarré, lecture de {INPUT}. Ctrl+C pour arrêter.", flush=True)
        durations = follow(query, stop)
        if durations:
            print(f"{len(durations)} lots, durée moyenne {sum(durations.values()) / len(durations):.2f} s, "
                  f"maximum {max(durations.values()):.2f} s", flush=True)
        if stop.is_set():
            print("Job arrêté. Relancer sans --reset pour reprendre.", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
