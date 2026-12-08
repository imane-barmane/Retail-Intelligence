"""Analyse distribuée des transactions Online Retail II avec les RDDs."""

import json
import os
import re
import sys
from decimal import ROUND_HALF_UP, Decimal
from operator import add
from pathlib import Path
from time import perf_counter

from openpyxl import load_workbook
from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType
from rdd_basics import EXPECTED_COUNT, SCHEMA, SOURCE, take_preview

REPORT = Path(__file__).resolve().parents[1] / "results" / "rdd_analysis_report.json"
WORKBOOK = SOURCE.with_suffix(".xlsx")
PARTITIONS = 2
WORDS = re.compile(r"[^\W\d_]+")


def workbook_periods():
    """Relève les dimensions des feuilles et vérifie leur frontière via trois lignes."""
    workbook = load_workbook(WORKBOOK, read_only=True, data_only=True)
    periods = []
    checkpoints = {}
    offset = 0
    try:
        for sheet in workbook.worksheets:
            count = sheet.max_row - 1
            periods.append({"feuille": sheet.title, "lignes": count})
            # On vérifie les lignes qui encadrent le passage à la deuxième feuille.
            positions = (1, count) if offset == 0 else (1,)
            for position in positions:
                cells = next(sheet.iter_rows(
                    min_row=position + 1, max_row=position + 1, values_only=True
                ))
                checkpoints[offset + position - 1] = tuple(
                    str(cells[index]) for index in (0, 1, 3, 4, 5)
                )
            offset += count
    finally:
        workbook.close()
    if len(periods) != 2 or offset != EXPECTED_COUNT:
        raise ValueError(f"Dimensions inattendues dans le classeur : {periods}")
    return periods, checkpoints


def parse_transactions(rows, boundary, checkpoints):
    """Attribue la période avant le shuffle et convertit les nombres sans flottants."""
    for index, row in enumerate(rows):
        invoice, product, description, quantity, date, price, customer, country = row
        if index in checkpoints and (invoice, product, quantity, date, price) != checkpoints[index]:
            raise ValueError(f"CSV et classeur divergent à la ligne de données {index + 1}.")
        quantity = int(quantity)
        price = Decimal(price)
        # Ces bornes garantissent des produits et des sommes exacts en précision 28.
        if (
            not price.is_finite()
            or abs(price) >= 10**6
            or price.as_tuple().exponent < -6
            or abs(quantity) >= 10**6
        ):
            raise ValueError(f"Valeurs numériques hors limites à la ligne {index + 1}.")
        period = 0 if index < boundary else 1
        yield period, invoice, product, description, quantity, price, customer, country


def line_amount(row):
    return row[4] * row[5]


def partition_totals(rows):
    count = 0
    total = Decimal(0)
    for row in rows:
        count += 1
        total += line_amount(row)
    yield count, total


def unique_clients(rows):
    return rows.map(lambda row: row[6]).filter(bool).distinct(PARTITIONS)


def presentation_amount(amount):
    return amount.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def analyze(spark):
    times = {}
    persisted = []

    def timed(label, operation):
        start = perf_counter()
        result = operation()
        times[label] = round(perf_counter() - start, 3)
        print(f"{label} : {times[label]:.3f} s", flush=True)
        return result

    def persist(rdd):
        persisted.append(rdd.persist(StorageLevel.MEMORY_AND_DISK))
        return rdd

    try:
        periods, checkpoints = timed("verification_classeur", workbook_periods)
        # Lire le prix comme texte avant Decimal conserve toute la précision du CSV.
        csv_schema = StructType([StructField(field.name, StringType()) for field in SCHEMA])
        raw = (
            spark.read.schema(csv_schema)
            .option("header", True)
            .option("multiLine", True)
            .option("escape", '"')
            .option("enforceSchema", False)
            .option("mode", "FAILFAST")
            .csv(SOURCE.as_uri())
            .rdd
        )
        input_partitions = raw.getNumPartitions()
        if input_partitions != 1:
            raise ValueError("Le repérage des feuilles requiert une lecture ordonnée en une partition.")
        boundary = periods[0]["lignes"]
        original = persist(raw.mapPartitions(
            lambda rows: parse_transactions(rows, boundary, checkpoints)
        ))
        total = timed("lecture_validation_et_cache", original.count)
        if total != EXPECTED_COUNT:
            raise ValueError(f"{total} transactions lues, {EXPECTED_COUNT} attendues.")

        # Même calcul à chaud avant et après repartitionnement. Le shuffle est chronométré à part.
        before = timed("calcul_sur_une_partition", lambda: original.mapPartitions(
            partition_totals
        ).take(input_partitions))
        transactions = persist(original.repartition(PARTITIONS))
        shuffled_count = timed("repartitionnement_et_cache", transactions.count)
        original.unpersist(blocking=True)
        after = timed("calcul_sur_deux_partitions", lambda: transactions.mapPartitions(
            partition_totals
        ).take(PARTITIONS))
        if (
            total != shuffled_count
            or sum(count for count, _ in after) != total
            or sum(amount for _, amount in after) != before[0][1]
        ):
            raise ValueError("Le partitionnement a changé le total des lignes ou des montants.")

        statistics = timed("statistiques_et_actions", lambda: descriptive_stats(transactions))
        transformations = timed("filtres_et_valeurs_distinctes", lambda: transformations_report(
            transactions
        ))
        by_period = timed("union_et_clients_par_periode", lambda: analyze_periods(
            transactions, periods, persist
        ))
        by_country, products, grouped = timed("agregations_cle_valeur", lambda: analyze_pairs(
            transactions, statistics["echantillon"]
        ))
        words = timed("word_count", lambda: word_count(transactions))
        return {
            "spark": {
                "version": spark.version,
                "master": spark.sparkContext.master,
                "sql_shuffle_partitions": int(spark.conf.get("spark.sql.shuffle.partitions")),
            },
            "transactions": total,
            "colonnes": len(SCHEMA),
            "statistiques": statistics,
            "transformations": transformations,
            "par_periode": by_period,
            "par_pays": by_country,
            "top_10_produits_quantites_positives": products,
            "group_by_key_echantillon": grouped,
            "word_count": {
                "population": "Descriptions des lignes de transactions, produits répétés inclus.",
                "tokenisation": "Suites de lettres Unicode après normalisation de la casse.",
                "top_20": words,
            },
            "partitionnement": {
                "lecture_csv_multiligne": input_partitions,
                "apres_repartition": transactions.getNumPartitions(),
                "lignes_par_partition_avant": [count for count, _ in before],
                "lignes_par_partition_apres": [count for count, _ in after],
                "protocole": "Même parcours de comptage et de somme sur les RDDs en cache. "
                "Le coût du shuffle et de la mise en cache est mesuré séparément. "
                "Le lecteur CSV initial reste à une seule partition.",
            },
            "temps_secondes": times,
            "anomalies_techniques": [],
            "notes": [
                (
                    "Les montants signés sont des sommes brutes de quantité × prix, "
                    "avant validation des règles de nettoyage."
                ),
                (
                    "Les montants Decimal sont représentés par des chaînes dans le JSON. "
                    "Les agrégats par pays sont arrondis au centime pour la présentation."
                ),
            ],
        }
    finally:
        for rdd in reversed(persisted):
            rdd.unpersist(blocking=True)


def descriptive_stats(transactions):
    amounts = transactions.map(line_amount)
    quantities = transactions.map(lambda row: row[4])
    rows = take_preview(transactions, 5)
    sample = transactions.context.parallelize(rows, numSlices=1)
    # L'aperçu provient d'une partition du RDD d'analyse, après repartitionnement.
    first = sample.first()
    sample.map(lambda row: (row[1], row[2])).foreach(
        lambda pair: print(f"foreach sur l'échantillon : {pair}")
    )
    return {
        "montant_brut_signe": amounts.reduce(add),
        "quantite_signee_totale": quantities.sum(),
        "quantite_min": quantities.min(),
        "quantite_max": quantities.max(),
        "quantite_moyenne": quantities.mean(),
        "plus_grands_montants_ligne": amounts.top(5),
        "premiere_ligne_echantillon": first,
        "echantillon": rows,
    }


def transformations_report(transactions):
    cancellations = transactions.filter(lambda row: row[1].upper().startswith("C"))
    negatives = transactions.filter(lambda row: row[4] < 0)
    return {
        "lignes_facture_annulee": cancellations.count(),
        "factures_annulees_distinctes": cancellations.map(
            lambda row: row[1]
        ).distinct(PARTITIONS).count(),
        "lignes_quantite_negative": negatives.count(),
        "lignes_quantite_negative_sur_facture_annulee": cancellations.filter(
            lambda row: row[4] < 0
        ).count(),
        "produits_distincts": transactions.map(lambda row: row[2]).filter(
            bool
        ).distinct(PARTITIONS).count(),
        "clients_identifies_distincts": unique_clients(transactions).count(),
        "pays_distincts": transactions.map(lambda row: row[7]).filter(
            bool
        ).distinct(PARTITIONS).count(),
        "lignes_sans_identifiant_client": transactions.filter(lambda row: not row[6]).count(),
        "lignes_sans_description": transactions.filter(lambda row: row[3] is None).count(),
    }


def analyze_periods(transactions, periods, persist):
    first = transactions.filter(lambda row: row[0] == 0)
    second = transactions.filter(lambda row: row[0] == 1)
    counts = first.union(second).map(lambda row: (row[0], 1)).countByKey()
    if [counts[index] for index in (0, 1)] != [period["lignes"] for period in periods]:
        raise ValueError(f"L'union des périodes diverge des comptes du classeur : {counts}")
    clients_first = persist(unique_clients(first))
    clients_second = persist(unique_clients(second))

    def summarize(clients):
        # Les ensembles sont des identifiants distincts, avec une borne explicite.
        identifiers = sorted(take_preview(clients, 10_001))
        if len(identifiers) > 10_000:
            raise ValueError("Le nombre d'identifiants dépasse la limite du rapport.")
        return {"nombre": len(identifiers), "identifiants": identifiers}

    return {
        "provenance": "Ordre du CSV produit par convert_dataset.py, dimensions et lignes "
        "à la frontière vérifiées dans le classeur original avant repartitionnement.",
        "feuilles": periods,
        "transactions_apres_union": sum(counts.values()),
        "clients_communs": summarize(clients_first.intersection(clients_second)),
        "clients_uniquement_premiere_feuille": summarize(clients_first.subtract(clients_second)),
        "clients_uniquement_seconde_feuille": summarize(clients_second.subtract(clients_first)),
    }


def analyze_pairs(transactions, sample):
    # Le domaine des clés de pays est petit et les montants sont agrégés avant le tri.
    amounts = transactions.map(lambda row: (row[7], line_amount(row))).reduceByKey(
        add, PARTITIONS
    ).mapValues(presentation_amount).sortByKey(numPartitions=1)
    counts = transactions.map(lambda row: (row[7], 1)).countByKey()
    countries = [
        {"pays": country, "lignes": counts[country], "montant_brut_signe": amount}
        for country, amount in take_preview(amounts, len(counts))
    ]
    products = transactions.filter(lambda row: row[4] > 0).map(
        lambda row: (row[2], row[4])
    ).reduceByKey(add, PARTITIONS).sortBy(lambda pair: (-pair[1], pair[0]), numPartitions=1)
    grouped = transactions.context.parallelize(sample, numSlices=1).map(
        lambda row: (row[1], (row[2], row[4], line_amount(row)))
    ).groupByKey(numPartitions=1).mapValues(list).take(len(sample))
    return countries, take_preview(products, 10), grouped


def word_count(transactions):
    return transactions.filter(lambda row: row[3] is not None).flatMap(
        lambda row: WORDS.findall(row[3].casefold())
    ).map(lambda word: (word, 1)).reduceByKey(add, PARTITIONS).top(
        20, key=lambda pair: (pair[1], pair[0])
    )


def main():
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    spark = (
        SparkSession.builder.appName("RetailIntelligenceRDDAnalysis")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "50")
        .getOrCreate()
    )
    try:
        start = perf_counter()
        report = analyze(spark)
        report["temps_secondes"]["analyse_totale"] = round(perf_counter() - start, 3)
        REPORT.parent.mkdir(parents=True, exist_ok=True)
        REPORT.write_text(
            json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n",
            encoding="utf-8",
        )
        print(f"Top 20 des mots par ligne de transaction : {report['word_count']['top_20']}")
        print(f"Rapport enregistré dans {REPORT}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
