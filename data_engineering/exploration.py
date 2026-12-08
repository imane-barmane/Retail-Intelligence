"""Explore Online Retail II avec les DataFrames et les fonctions natives de Spark."""

import json
import os
import sys
from decimal import Decimal
from pathlib import Path
from time import perf_counter

from pyspark import StorageLevel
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
SOURCE = ROOT / "data" / "raw" / "online_retail_II.csv"
RESULTS = ROOT / "results"
COLUMNS = ("Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country")
DATE_FORMAT = "yyyy-MM-dd HH:mm:ss"
DATE_PATTERN = r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$"
INTEGER_PATTERN = r"^[+-]?\d+$"
PRICE_PATTERN = r"^[+-]?\d+(?:\.\d+)?$"
SPECIAL_CODES = ("POST", "DOT", "D", "M", "C2", "BANK CHARGES", "AMAZONFEE", "ADJUST", "ADJUST2")


def count_if(condition):
    return F.count(F.when(condition, 1))


def records(frame):
    """Récupère les lignes d'un résultat agrégé ou explicitement borné."""
    return [row.asDict(recursive=True) for row in frame.toLocalIterator()]


def present(column):
    return column.isNotNull() & (F.length(F.trim(column)) > 0)


def inspect_formats(raw):
    """Mesure les formats dans le CSV textuel avant toute conversion."""
    price = F.col("Price")
    profile = raw.agg(
        count_if(present(F.col("InvoiceDate")) & ~F.col("InvoiceDate").rlike(DATE_PATTERN))
        .alias("dates_hors_format"),
        count_if(present(F.col("Quantity")) & ~F.col("Quantity").rlike(INTEGER_PATTERN))
        .alias("quantites_hors_format"),
        count_if(present(price) & ~price.rlike(PRICE_PATTERN)).alias("prix_hors_format"),
        F.max(F.when(price.rlike(PRICE_PATTERN), F.length(F.regexp_extract(
            price, r"^[+-]?(\d+)", 1
        )))).alias("chiffres_max_partie_entiere_prix"),
        F.max(F.when(price.rlike(PRICE_PATTERN), F.length(F.regexp_extract(
            price, r"\.(\d+)$", 1
        )))).alias("decimales_max_prix"),
    ).first().asDict()
    profile["exemples"] = records(raw.select("Invoice", "Quantity", "InvoiceDate", "Price").limit(5))
    scale = max(2, profile["decimales_max_prix"] or 0)
    # On réserve au moins 8 chiffres entiers tout en respectant les valeurs observées.
    precision = max(8, profile["chiffres_max_partie_entiere_prix"] or 0) + scale
    if precision + 11 > 38:
        raise ValueError("La précision observée excède la capacité du produit décimal Spark.")
    types = {
        "Quantity": IntegerType(),
        "InvoiceDate": TimestampType(),
        "Price": DecimalType(precision, scale),
    }
    schema = StructType([StructField(name, types.get(name, StringType())) for name in COLUMNS])
    return profile, schema


def typed_projection(raw, schema):
    """Applique le contrat de types et conserve les valeurs brutes pour les diagnostics."""
    expressions = []
    for field in schema:
        column = F.col(field.name)
        if isinstance(field.dataType, TimestampType):
            value = F.when(column.rlike(DATE_PATTERN), F.try_to_timestamp(column, F.lit(DATE_FORMAT)))
        elif isinstance(field.dataType, IntegerType):
            value = F.when(column.rlike(INTEGER_PATTERN), column.try_cast(field.dataType))
        elif isinstance(field.dataType, DecimalType):
            value = F.when(column.rlike(PRICE_PATTERN), column.try_cast(field.dataType))
        else:
            value = column
        expressions.append(value.alias(field.name))
    return raw.select(*expressions, F.struct(*COLUMNS).alias("_source"))


def missing_values(frame, schema, total):
    expressions = []
    for index, field in enumerate(schema):
        source = F.col("_source").getField(field.name)
        typed = F.col(field.name)
        expressions.extend((
            count_if(source.isNull()).alias(f"source_null_{index}"),
            count_if(source == "").alias(f"vide_{index}"),
            count_if((source != "") & (F.trim(source) == "")).alias(f"espaces_{index}"),
            count_if(typed.isNull()).alias(f"null_{index}"),
            count_if(present(source) & typed.isNull()).alias(f"echec_{index}"),
        ))
    counts = frame.agg(*expressions).first()
    return {
        field.name: {
            "nulles_source": counts[f"source_null_{index}"],
            "chaines_vides_source": counts[f"vide_{index}"],
            "chaines_espaces_source": counts[f"espaces_{index}"],
            "nulles_apres_typage": counts[f"null_{index}"],
            "pourcentage_nulles_source": round(100 * counts[f"source_null_{index}"] / total, 6),
            "pourcentage_nulles_apres_typage": round(100 * counts[f"null_{index}"] / total, 6),
            "echecs_conversion": counts[f"echec_{index}"],
        }
        for index, field in enumerate(schema)
    }


def exact_duplicates(raw):
    # L'égalité s'applique aux huit champs bruts, espaces compris.
    counts = raw.groupBy(*COLUMNS).count().filter(F.col("count") > 1)
    return counts.agg(
        F.count("*").alias("groupes"),
        F.coalesce(F.sum("count"), F.lit(0)).alias("lignes_dans_les_groupes"),
        F.coalesce(F.sum(F.col("count") - 1), F.lit(0)).alias("lignes_excedentaires"),
    ).first().asDict()


def enrich(frame):
    quantity, price = F.col("Quantity"), F.col("Price")
    cancelled = F.upper("Invoice").startswith("C")
    valid_price = price > 0
    return (
        frame.withColumn("amount", quantity * price)
        .withColumn("annee", F.year("InvoiceDate"))
        .withColumn("mois", F.month("InvoiceDate"))
        .withColumn("annulation", cancelled)
        .withColumn("categorie", F.when(cancelled, "annulation")
                    .when((quantity < 0) & valid_price, "retour_potentiel")
                    .when((quantity > 0) & valid_price, "achat")
                    .otherwise("autre_anomalie"))
    )


def global_indicators(frame):
    quantity, price = F.col("Quantity"), F.col("Price")
    cancelled = F.col("annulation")
    return frame.agg(
        F.sum("amount").alias("montant_brut_signe"),
        F.sum(quantity).alias("quantite_signee"),
        F.countDistinct(F.when(present(F.col("StockCode")), F.col("StockCode"))).alias("produits_distincts"),
        F.countDistinct(F.when(present(F.col("Customer ID")), F.col("Customer ID"))).alias("clients_distincts"),
        F.countDistinct(F.when(present(F.col("Invoice")), F.col("Invoice"))).alias("factures_distinctes"),
        F.countDistinct(F.when(present(F.col("Country")), F.col("Country"))).alias("pays_distincts"),
        F.date_format(F.min("InvoiceDate"), DATE_FORMAT).alias("date_min"),
        F.date_format(F.max("InvoiceDate"), DATE_FORMAT).alias("date_max"),
        F.countDistinct(F.when(cancelled, F.col("Invoice"))).alias("factures_annulees_distinctes"),
        count_if(cancelled).alias("lignes_annulees"),
        count_if(quantity < 0).alias("quantites_negatives"),
        count_if(quantity == 0).alias("quantites_zero"),
        count_if(quantity.isNull()).alias("quantites_nulles"),
        count_if(price < 0).alias("prix_negatifs"),
        count_if(price == 0).alias("prix_zero"),
        count_if(price.isNull()).alias("prix_nuls"),
        count_if(cancelled & (quantity < 0)).alias("annulations_et_quantites_negatives"),
        count_if(~present(F.col("Customer ID"))).alias("clients_manquants"),
        count_if(~present(F.col("Description"))).alias("descriptions_manquantes"),
        count_if(F.col("amount").isNull()).alias("montants_nuls"),
    ).first().asDict()


def code_anomalies(frame):
    code = F.col("StockCode")
    unusual = present(code) & ~code.rlike(r"^[0-9]{5}[A-Za-z]{0,3}$")
    special = F.upper(code).isin(*SPECIAL_CODES)
    description_signal = F.lower(F.trim("Description")).rlike(
        r"^(postage|bank charges|manual|discount|adjustment|amazon fee|damaged|lost)(\b|$)"
    )
    signals = frame.agg(
        count_if(unusual).alias("lignes_code_hors_motif"),
        count_if(special).alias("lignes_codes_speciaux"),
        count_if(description_signal).alias("lignes_description_signal"),
        count_if(special | description_signal).alias("lignes_candidates_non_commerciales"),
    ).first().asDict()
    # Ces règles servent au repérage, y compris pour les variantes de codes légitimes.
    by_code = frame.filter(unusual | special).groupBy("StockCode").agg(
        F.count("*").alias("lignes"),
        F.min("Description").alias("exemple_description"),
        F.sum("amount").alias("montant_brut_signe"),
    ).orderBy(F.desc("lignes"), "StockCode").limit(30)
    return {
        **signals,
        "motif_code_usuel": "Cinq chiffres, suivis éventuellement de une à trois lettres.",
        "codes_speciaux_recherches": SPECIAL_CODES,
        "interpretation": "Indices heuristiques à examiner avant toute décision de nettoyage.",
        "codes_a_examiner_top_30": records(by_code),
    }


def commercial_analysis(frame):
    countries = records(frame.groupBy("Country").agg(
        F.count("*").alias("lignes"), F.sum("amount").alias("montant_brut_signe")
    ).orderBy(F.desc("lignes"), "Country"))
    products = frame.filter((F.col("Quantity") > 0) & present(F.col("StockCode")))
    ranking = products.groupBy("StockCode").agg(
        F.sum("Quantity").alias("quantite_positive")
    ).orderBy(F.desc("quantite_positive"), "StockCode")
    monthly = frame.groupBy("annee", "mois").agg(
        F.count("*").alias("lignes"), F.sum("amount").alias("montant_brut_signe")
    ).orderBy("annee", "mois")
    return {
        "devise": "GBP",
        "definition_montant": "Somme brute signée de Quantity × Price, avant validation des règles métier.",
        "top_10_pays_par_nombre_de_lignes": countries[:10],
        "par_pays": countries,
        "classement_produits_quantites_positives": records(ranking),
        "par_mois": records(monthly),
    }


def compare_with_rdd(dimensions, indicators):
    previous = json.loads((RESULTS / "rdd_analysis_report.json").read_text(encoding="utf-8"))
    transforms = previous["transformations"]
    stats = previous["statistiques"]
    amounts = {
        "lignes": (dimensions["lignes"], previous["transactions"]),
        "colonnes": (dimensions["colonnes_sources"], previous["colonnes"]),
        "montant_brut_signe": (indicators["montant_brut_signe"], Decimal(stats["montant_brut_signe"])),
        "quantite_signee": (indicators["quantite_signee"], stats["quantite_signee_totale"]),
    }
    fields = {
        "factures_annulees_distinctes": "factures_annulees_distinctes",
        "lignes_annulees": "lignes_facture_annulee",
        "quantites_negatives": "lignes_quantite_negative",
        "produits_distincts": "produits_distincts",
        "clients_distincts": "clients_identifies_distincts",
        "pays_distincts": "pays_distincts",
    }
    amounts.update({name: (indicators[name], transforms[key]) for name, key in fields.items()})
    return {
        name: {
            "dataframe": actual, "rdd": expected, "accord": actual == expected,
            "ecart": actual - expected if actual is not None else None,
        }
        for name, (actual, expected) in amounts.items()
    }


def analyze(spark):
    times = {}

    def timed(label, operation):
        start = perf_counter()
        result = operation()
        times[label] = round(perf_counter() - start, 3)
        print(f"{label} : {times[label]:.3f} s", flush=True)
        return result

    # Le caractère NUL marque les champs absents. Un champ cité vide reste une chaîne vide.
    raw_schema = StructType([StructField(name, StringType()) for name in COLUMNS])
    raw = (
        spark.read.schema(raw_schema)
        .options(header=True, multiLine=True, quote='"', escape='"', enforceSchema=False,
                 mode="FAILFAST", nullValue="\x00", emptyValue="")
        .csv(SOURCE.as_uri()).persist(StorageLevel.MEMORY_AND_DISK)
    )
    frame = None
    try:
        profile, schema = timed("profil_formats_source", lambda: inspect_formats(raw))
        frame = enrich(typed_projection(raw, schema)).persist(StorageLevel.MEMORY_AND_DISK)
        typed = frame.select(*COLUMNS)
        typed.printSchema()
        total = timed("comptage_et_cache", typed.count)
        dimensions = {"lignes": total, "colonnes_sources": len(typed.columns)}
        typed.show(5, truncate=32, vertical=False)
        missing = timed("valeurs_manquantes_et_conversions", lambda: missing_values(frame, schema, total))
        duplicates = timed("doublons_exacts", lambda: exact_duplicates(raw))
        raw.unpersist(blocking=True)

        indicators = timed("indicateurs_globaux", lambda: global_indicators(frame))
        numeric = frame.select("Quantity", "Price", "amount")
        descriptive = timed("describe_et_summary", lambda: {
            "describe": records(numeric.describe()),
            "summary": records(numeric.summary("25%", "50%", "75%")),
            "note": "Les quartiles de summary sont approchés par Spark.",
        })
        categories = records(frame.groupBy("categorie").agg(
            F.count("*").alias("lignes"), F.sum("amount").alias("montant_brut_signe")
        ).orderBy("categorie"))
        codes = timed("codes_et_signaux_non_commerciaux", lambda: code_anomalies(frame))
        commercial = timed("agregations_commerciales", lambda: commercial_analysis(frame))
        commercial["indicateurs_globaux"] = {
            key: indicators[key] for key in (
                "montant_brut_signe", "quantite_signee", "produits_distincts",
                "clients_distincts", "factures_distinctes", "pays_distincts", "date_min", "date_max",
            )
        }
        comparisons = compare_with_rdd(dimensions, indicators)
        warnings = []
        failures = {name: item["echecs_conversion"] for name, item in missing.items()
                    if item["echecs_conversion"]}
        if failures:
            warnings.append(f"Échecs de conversion sur valeurs non vides : {failures}.")
        differences = [name for name, item in comparisons.items() if not item["accord"]]
        if differences:
            warnings.append(f"Écarts RDD/DataFrame à examiner : {differences}.")

        # Exemple borné de distinct() sur un domaine catégoriel de petite taille.
        country_examples = records(typed.select("Country").distinct().orderBy("Country").limit(10))
        return {
            "spark": {"version": spark.version, "master": spark.sparkContext.master,
                      "sql_shuffle_partitions": int(spark.conf.get("spark.sql.shuffle.partitions")),
                      "fuseau_session": spark.conf.get("spark.sql.session.timeZone")},
            "schema": typed.schema.jsonValue(),
            "type_montant": frame.schema["amount"].dataType.simpleString(),
            "profil_formats_source": {**profile, "format_date": DATE_FORMAT,
                                      "note_date": "Timestamps du CSV sans offset, interprétés en UTC pour préserver les heures affichées."},
            "dimensions": dimensions,
            "statistiques_descriptives": descriptive,
            "valeurs_manquantes": missing,
            "doublons_exacts": duplicates,
            "anomalies": {
                **{key: value for key, value in indicators.items()
                   if key not in commercial["indicateurs_globaux"]},
                "codes_produits": codes,
                "categories": categories,
                "regles_categories": "Priorité au préfixe C. Avec prix positif, quantité négative = "
                "retour potentiel et quantité positive = achat. Autres lignes = autre anomalie.",
            },
            "commercial_preliminaire": commercial,
            "exemples_pays_distincts": country_examples,
            "comparaison_rdd": comparisons,
            "temps_secondes": times,
            "avertissements": warnings,
        }
    finally:
        if frame is not None:
            frame.unpersist(blocking=True)
        raw.unpersist(blocking=True)


def main():
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    spark = (
        SparkSession.builder.appName("RetailIntelligenceExploration")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "50")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    try:
        start = perf_counter()
        report = analyze(spark)
        report["temps_secondes"]["analyse_totale"] = round(perf_counter() - start, 3)
        RESULTS.mkdir(parents=True, exist_ok=True)
        path = RESULTS / "eda_report.json"
        path.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
        print(f"Rapport enregistré : {path}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
