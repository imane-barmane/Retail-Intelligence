"""Analyse avancée des DataFrames Retail Intelligence en mémoire."""

import json
import os
import re
import sys
from contextlib import redirect_stdout
from decimal import Decimal
from io import StringIO
from statistics import median
from time import perf_counter
from urllib.parse import unquote, urlsplit

from exploration import (
    COLUMNS,
    RESULTS,
    SOURCE,
    count_if,
    present,
    records,
    typed_projection,
)
from preprocessing import (
    CATEGORIES,
    add_features,
    build_views,
    classify,
    complete_descriptions,
    description_reference,
    normalize,
)
from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType


def prepared_views(spark, eda):
    """Réutilise les transformations validées sans rejouer l'audit du prétraitement."""
    raw_schema = StructType([StructField(name, StringType()) for name in COLUMNS])
    raw = spark.read.schema(raw_schema).options(
        header=True, multiLine=True, quote='"', escape='"', enforceSchema=False,
        mode="FAILFAST", nullValue="\x00", emptyValue="",
    ).csv(SOURCE.as_uri())
    typed_schema = StructType.fromJson(eda["schema"])
    normalized = normalize(typed_projection(
        raw.dropDuplicates(list(COLUMNS)), typed_schema
    ).select(*COLUMNS)).persist(StorageLevel.MEMORY_AND_DISK)
    try:
        reference = description_reference(normalized)
        clean = add_features(classify(complete_descriptions(normalized, reference)))
        clean = clean.persist(StorageLevel.MEMORY_AND_DISK)
        try:
            # Matérialise le résultat réutilisé par tous les blocs d'analyse.
            clean.count()
        except Exception:
            clean.unpersist()
            raise
        return build_views(clean)
    finally:
        normalized.unpersist(blocking=True)


def business_checks(clean):
    negatives = clean.filter(F.col("quantity") < 0)
    by_type = records(negatives.groupBy("transaction_type").agg(
        F.count("*").alias("lignes"), F.sum("quantity").alias("quantite_signee"),
        F.sum("amount").alias("montant_signe"),
    ).orderBy("transaction_type"))
    rejected = records(clean.filter(F.col("is_cancellation") & (F.col("transaction_type") == "invalid"))
                       .select("invoice_source", "stock_code_source", "description", "quantity",
                               "unit_price", "amount", "is_test", "is_zero_quantity")
                       .orderBy("invoice_source", "stock_code_source", "description"))
    adjustments = clean.filter(F.col("transaction_type") == "adjustment").groupBy(
        "stock_code", "description"
    ).agg(F.count("*").alias("lignes"), F.sum("quantity").alias("quantite_signee"),
          F.sum("amount").alias("montant_signe")).orderBy("stock_code", "description")

    collision_codes = clean.groupBy("stock_code").agg(
        F.countDistinct("stock_code_source").alias("variantes_source")
    ).filter(F.col("variantes_source") > 1).select("stock_code")
    variants = (clean.join(collision_codes, "stock_code", "inner").groupBy(
        "stock_code", "stock_code_source"
    ).agg(
        F.count("*").alias("lignes"),
        F.sort_array(F.collect_set(F.when(
            F.col("description_status") == "original", F.upper(F.trim("description"))
        ))).alias("descriptions_originales_normalisees"),
    )).persist(StorageLevel.MEMORY_AND_DISK)
    try:
        a, b = variants.alias("a"), variants.alias("b")
        pairs = a.join(b, (F.col("a.stock_code") == F.col("b.stock_code"))
                       & (F.col("a.stock_code_source") < F.col("b.stock_code_source")), "inner")
        a_desc = F.col("a.descriptions_originales_normalisees")
        b_desc = F.col("b.descriptions_originales_normalisees")
        evidence = records(pairs.select(
            F.col("a.stock_code").alias("stock_code"),
            F.col("a.stock_code_source").alias("source_a"),
            F.col("b.stock_code_source").alias("source_b"),
            F.size(F.array_intersect(a_desc, b_desc)).alias("descriptions_communes"),
            F.when((F.size(a_desc) == 0) | (F.size(b_desc) == 0), "donnees_insuffisantes")
            .when(F.size(F.array_intersect(a_desc, b_desc)) == 0, "descriptions_disjointes")
            .when(a_desc == b_desc, "descriptions_identiques")
            .otherwise("descriptions_partiellement_communes").alias("indice"),
        ).orderBy("stock_code", "source_a", "source_b"))
        variant_rows = records(variants.orderBy("stock_code", "stock_code_source"))
    finally:
        variants.unpersist(blocking=True)
    return {
        "quantites_negatives_par_type": by_type,
        "explication_retours": "La règle return s'applique aux quantités négatives restantes après "
        "les règles prioritaires. La répartition observée indique lesquelles les ont absorbées.",
        "factures_c_invalides": rejected,
        "ajustements_par_code_et_description": records(adjustments),
        "collisions": {
            "codes_normalises_concernes": len({row["stock_code"] for row in variant_rows}),
            "formes_sources": variant_rows, "comparaisons": evidence,
            "interpretation": "Les variantes diffèrent textuellement par casse ou espaces extérieurs. "
            "Des descriptions disjointes sont un indice de produits potentiellement distincts, "
            "sans preuve d'identité ou de différence de produit.",
        },
    }


def product_rankings(sales):
    products = sales.groupBy("country", "stock_code").agg(
        F.sum("quantity").alias("quantite"), F.sum("amount").alias("montant_ventes_positives")
    )
    by_quantity = Window.partitionBy("country").orderBy(F.desc("quantite"))
    stable_order = Window.partitionBy("country").orderBy(F.desc("quantite"), F.asc("stock_code"))
    ranked = products.select(
        "*", F.rank().over(by_quantity).alias("rank"), F.dense_rank().over(by_quantity).alias("dense_rank"),
        F.row_number().over(stable_order).alias("row_number"),
    )
    top = ranked.filter(F.col("row_number") <= 5).orderBy("country", "row_number")
    validation = ranked.agg(
        count_if((F.col("dense_rank") > F.col("rank"))
                 | (F.col("rank") > F.col("row_number"))).alias("rangs_incoherents"),
        F.countDistinct("country").alias("pays"),
        F.sum("quantite").alias("quantite"),
        F.sum("montant_ventes_positives").alias("montant"),
        count_if(F.col("rank") != F.col("dense_rank")).alias("rangs_avec_saut"),
        count_if(F.col("rank") != F.col("row_number")).alias("lignes_departagees"),
    ).first().asDict()
    return {
        "top_5_par_pays": records(top),
        "validation": validation,
        "regles": {
            "rank": "Même rang pour les ex æquo, puis saut de rang.",
            "dense_rank": "Même rang pour les ex æquo, sans saut.",
            "row_number": "Position unique par quantité décroissante puis stock_code croissant. "
            "Le top contient au plus cinq produits par pays.",
        },
    }, top


def time_series(sales, clean):
    bounds = clean.agg(F.min("transaction_date").alias("first_date"),
                       F.max("transaction_date").alias("last_date"))
    calendar = bounds.select(
        "last_date", F.explode(F.sequence(F.trunc("first_date", "month"),
                                         F.trunc("last_date", "month"),
                                         F.expr("INTERVAL 1 MONTH"))).alias("mois"),
    )
    monthly = sales.groupBy(F.trunc("transaction_date", "month").alias("mois")).agg(
        F.sum("amount").alias("montant_ventes_positives"), F.count("*").alias("lignes"),
    )
    ordered = Window.orderBy("mois")
    frame = calendar.join(monthly, "mois", "left").fillna(
        {"montant_ventes_positives": 0, "lignes": 0}
    ).withColumn("montant_mois_precedent", F.lag("montant_ventes_positives").over(ordered))
    frame = frame.withColumn("variation_absolue", F.col("montant_ventes_positives")
                             - F.col("montant_mois_precedent"))
    return records(frame.select(
        F.date_format("mois", "yyyy-MM").alias("year_month"), "lignes", "montant_ventes_positives",
        "montant_mois_precedent", "variation_absolue",
        (100 * F.try_divide("variation_absolue", "montant_mois_precedent"))
        .cast("decimal(20,6)").alias("variation_pct"),
        ((F.trunc("last_date", "month") == F.col("mois"))
         & (F.col("last_date") < F.last_day("mois"))).alias("mois_final_incomplet"), "last_date",
    ).orderBy("year_month"))


def pivot_tables(sales, clean, months):
    by_sales = sales.groupBy("country", "year_month").agg(F.sum("amount").alias("montant"))
    sales_pivot = by_sales.groupBy("country").pivot("year_month", months).agg(F.sum("montant"))
    sales_rows = records(sales_pivot.fillna(0).orderBy("country"))
    by_type = clean.groupBy("country", "transaction_type").count()
    types_pivot = by_type.groupBy("country").pivot("transaction_type", list(CATEGORIES)).agg(F.sum("count"))
    type_rows = records(types_pivot.fillna(0).orderBy("country"))
    classic_sales = {row["country"]: row["total"] for row in records(
        sales.groupBy("country").agg(F.sum("amount").alias("total"))
    )}
    classic_counts = {row["country"]: row["count"] for row in records(clean.groupBy("country").count())}
    return {
        "ventes_positives_par_pays_mois": sales_rows,
        "lignes_par_pays_type": type_rows,
        "controle_ventes_par_pays": {row["country"]: sum(row[month] for month in months)
                                    for row in sales_rows} == classic_sales,
        "controle_lignes_par_pays": {row["country"]: sum(row[name] for name in CATEGORIES)
                                    for row in type_rows} == classic_counts,
    }


def build_references(clean):
    """Construit les référentiels utilisés par l'analyse et l'export."""
    customers = clean.filter(present(F.col("customer_id"))).select("customer_id").distinct()
    codes = clean.filter(present(F.col("stock_code"))).select("stock_code").distinct()
    # Le catalogue choisit une description observée, sans reprendre les imputations.
    descriptions = description_reference(clean.filter(F.col("description_status") == "original"))
    products = codes.join(descriptions.select(
        "stock_code", F.col("reference_description").alias("catalog_description")
    ), "stock_code", "left")
    return customers, products


def join_references(clean, sales):
    customers, products = build_references(clean)
    enriched = (sales.join(products, "stock_code", "left")
                .join(customers.withColumn("client_reference", F.lit(True)), "customer_id", "left"))
    product_counts = products.agg(
        F.count("*").alias("lignes"), F.countDistinct("stock_code").alias("cles"),
        count_if(F.col("catalog_description").isNull()).alias("descriptions_absentes"),
    ).first().asDict()
    client_counts = customers.agg(
        F.count("*").alias("lignes"), F.countDistinct("customer_id").alias("cles")
    ).first().asDict()
    enriched_stats = enriched.agg(
        F.count("*").alias("lignes"), F.sum("amount").alias("montant"),
        count_if(F.col("customer_id").isNull()).alias("sans_client"),
    ).first().asDict()
    checks = {
        "referentiel_clients": client_counts, "referentiel_produits": product_counts,
        "ventes_enrichies_left": enriched_stats,
        "ventes_clients_inner": sales.join(customers, "customer_id", "inner").count(),
        "ventes_produits_inner": sales.join(products, "stock_code", "inner").count(),
        "ventes_sans_cle_client_left_anti": sales.join(customers, "customer_id", "left_anti").count(),
        "transactions_clients_renseignes_non_reconnus": clean.filter(present(F.col("customer_id")))
        .join(customers, "customer_id", "left_anti").count(),
        "transactions_produits_non_reconnus": clean.join(products, "stock_code", "left_anti").count(),
    }
    return checks, products, enriched


def word_frequencies(frame, field):
    tokens = F.split(F.lower(F.col(field)), r"[^\p{L}]+")
    words = frame.select(F.explode(tokens).alias("mot")).filter(F.col("mot") != "")
    return records(words.groupBy("mot").count().orderBy(F.desc("count"), "mot").limit(20))


@F.udf(returnType=StringType())
def python_upper(value):
    return value.upper() if value is not None else None


def benchmark_upper(clean):
    # Même échantillon mis en cache pour les deux variantes. Une ligne NULL teste le contrat.
    sample = clean.select("description").sample(False, 0.08, seed=42).unionByName(
        clean.sparkSession.range(1).select(F.lit(None).cast("string").alias("description"))
    ).repartition(2).persist(StorageLevel.MEMORY_AND_DISK)
    try:
        size = sample.count()
        comparison = sample.select("description", F.upper("description").alias("native"),
                                   python_upper("description").alias("python"))
        different = comparison.filter(~F.col("native").eqNullSafe(F.col("python")))
        mismatches = different.count()
        examples = records(different.limit(10))
        expressions = {"native": F.upper("description"), "python": python_upper("description")}

        def evaluate(method):
            # Le hachage de chaque chaîne force la conversion et dépend de son contenu.
            return sample.agg(F.sum(F.xxhash64(expressions[method]).cast("decimal(38,0)"))
                              .alias("empreinte")).first()["empreinte"]

        for method in expressions:
            evaluate(method)
        timings = {name: [] for name in expressions}
        fingerprints = {}
        for order in (("native", "python"), ("python", "native"), ("native", "python")):
            for method in order:
                start = perf_counter()
                fingerprints[method] = evaluate(method)
                timings[method].append(round(perf_counter() - start, 3))
        return {
            "lignes": size, "ecarts_upper": mismatches, "exemples_ecarts": examples,
            "empreintes": fingerprints, "mesures_secondes": timings,
            "mediane_secondes": {key: median(value) for key, value in timings.items()},
            "protocole": "Deux partitions mises en cache, un échauffement par méthode puis trois "
            "mesures en alternant l'ordre. Somme des hachages des chaînes converties.",
        }
    finally:
        sample.unpersist(blocking=True)


def portable_source_path(plan, source, relative_path):
    """Remplace uniquement le chemin du CSV, dans ses formes URI et natives."""
    uri = urlsplit(source.as_uri())
    uri_path = (uri.netloc + uri.path).lstrip("/")
    uri_prefix = r"file:/+" if uri.netloc else r"file:/+(?:localhost/+)?"
    patterns = [uri_prefix + re.escape(path) for path in (uri_path, unquote(uri_path))]
    if source.drive:
        # Spark ou Hadoop peuvent employer des séparateurs natifs ou obliques.
        separator = r"[/\\]+"
        windows_path = separator.join(re.escape(part) for part in source.as_posix().lstrip("/").split("/"))
        if uri.netloc:
            prefix = r"[/\\]{2,}(?:\?[/\\]+UNC[/\\]+)?"
        else:
            prefix = r"(?:[/\\]{2,}\?[/\\]+)?"
        patterns.append(prefix + windows_path)
    else:
        patterns.append(re.escape(str(source)))

    # Ne touche ni à une URL distante ni à un autre fichier portant un nom voisin.
    pattern = r"(?<![\w%/\\])(?:" + "|".join(patterns) + r")(?=$|[\s\])},;'\"])"
    return re.sub(pattern, lambda _: relative_path.as_posix(), plan,
                  flags=re.IGNORECASE if source.drive else 0)


def explain_plan(frame):
    output = StringIO()
    with redirect_stdout(output):
        frame.explain(mode="formatted")
    plan = portable_source_path(output.getvalue(), SOURCE, SOURCE.relative_to(RESULTS.parent))
    operators = {
        "Exchange": "Redistribution des données selon les clés ou rassemblement en une partition.",
        "Sort": "Tri local aux partitions ou nécessaire à la fenêtre.",
        "HashAggregate": "Agrégation par hachage, souvent partielle puis finale.",
        "BroadcastHashJoin": "Jointure par diffusion d'un côté et recherche par clé.",
        "SortMergeJoin": "Jointure par fusion des deux côtés triés sur leurs clés.",
        "Window": "Calcul de fenêtre sur les lignes ordonnées d'un groupe.",
    }
    return {
        "plan_physique": plan,
        "operateurs_observes": {
            name: explanation for name, explanation in operators.items()
            if any(line.strip().startswith(f"({name}") or
                   line.strip().split(") ", 1)[-1].split(" ", 1)[0] == name
                   for line in plan.splitlines())
        },
        "note": "Plan physique au moment de explain, susceptible d'adaptation par Spark AQE.",
    }


def run(spark, eda, baseline):
    timings = {}

    def timed(label, action):
        start = perf_counter()
        result = action()
        timings[label] = round(perf_counter() - start, 3)
        print(f"{label} : {timings[label]:.3f} s", flush=True)
        return result

    views = timed("pretraitement_reutilise", lambda: prepared_views(spark, eda))
    clean, sales = views["df_clean"], views["df_sales"]
    try:
        profiles = timed("effectifs_et_montants", lambda: {
            name: frame.agg(F.count("*").alias("lignes"), F.sum("amount").alias("montant"),
                            F.sum("quantity").alias("quantite")).first().asDict()
            for name, frame in views.items()
        })
        baseline_views = baseline["dataframes"]
        quality = {
            "vues_conformes_pretraitement": all(
                row["lignes"] == baseline_views[name]["lignes"]
                and row["montant"] == Decimal(baseline_views[name]["montant_signe"])
                and row["quantite"] == baseline_views[name]["quantite_signee"]
                for name, row in profiles.items()
            ) and len(clean.columns) == baseline["dimensions"]["df_clean"][1],
        }
        if not quality["vues_conformes_pretraitement"]:
            raise ValueError("Les DataFrames reconstruits divergent du prétraitement validé.")
        business = timed("verifications_metier", lambda: business_checks(clean))
        rankings, ranking_plan = timed("classements", lambda: product_rankings(sales))
        timeline = timed("evolution_mensuelle", lambda: time_series(sales, clean))
        pivots = timed("tableaux_croises", lambda: pivot_tables(
            sales, clean, [row["year_month"] for row in timeline]
        ))
        joins, products, enriched = timed("referentiels_et_jointures", lambda: join_references(clean, sales))
        text = timed("frequences_textuelles", lambda: {
            "catalogue_unique": word_frequencies(products, "catalog_description"),
            "lignes_transactions_originales": word_frequencies(
                clean.filter(F.col("description_status") == "original"), "description"
            ),
            "populations": "Une description observée par code du catalogue. Pour les transactions, "
            "chaque ligne dédupliquée avec une description originale contribue au comptage.",
        })
        benchmark = timed("benchmark_upper", lambda: benchmark_upper(clean))
        aggregation = sales.groupBy("country").agg(F.sum("amount").alias("montant"))
        plans = timed("plans_physiques", lambda: {
            "agregation": explain_plan(aggregation), "jointure": explain_plan(enriched),
            "fenetre": explain_plan(ranking_plan),
        })
        sales_profile = profiles["df_sales"]
        validation = rankings["validation"]
        quality.update({
            "rangs_coherents_et_totaux_conserves": validation["rangs_incoherents"] == 0
            and validation["montant"] == sales_profile["montant"]
            and validation["quantite"] == sales_profile["quantite"]
            and validation["pays"] == len({row["country"] for row in rankings["top_5_par_pays"]}),
            "serie_mensuelle_conserve_ventes": sum(row["montant_ventes_positives"] for row in timeline)
            == sales_profile["montant"] and sum(row["lignes"] for row in timeline) == sales_profile["lignes"],
            "pivot_ventes_concorde": pivots["controle_ventes_par_pays"],
            "pivot_categories_concorde": pivots["controle_lignes_par_pays"],
            "cles_referentiels_uniques": all(joins[key]["lignes"] == joins[key]["cles"]
                                           for key in ("referentiel_clients", "referentiel_produits")),
            "left_conserve_lignes_et_montants": joins["ventes_enrichies_left"]["lignes"] == sales_profile["lignes"]
            and joins["ventes_enrichies_left"]["montant"] == sales_profile["montant"],
            "clients_absents_conserves": joins["ventes_sans_cle_client_left_anti"]
            == joins["ventes_enrichies_left"]["sans_client"] == sales_profile["lignes"] - joins["ventes_clients_inner"],
            "cles_renseignees_reconnues": joins["transactions_clients_renseignes_non_reconnus"] == 0
            and joins["transactions_produits_non_reconnus"] == 0
            and joins["ventes_produits_inner"] == sales_profile["lignes"],
            "ajustements_reconcilies": sum(row["lignes"] for row in business["ajustements_par_code_et_description"])
            == baseline["categories"]["adjustment"]["lignes"]
            and sum(row["montant_signe"] for row in business["ajustements_par_code_et_description"])
            == Decimal(baseline["categories"]["adjustment"]["montant_signe"]),
            "upper_concorde": benchmark["ecarts_upper"] == 0
            and benchmark["empreintes"]["native"] == benchmark["empreintes"]["python"],
        })
        warnings = [f"Contrôles à examiner : {', '.join(key for key, ok in quality.items() if not ok)}"] if not all(
            quality.values()
        ) else []
        return {
            "dataframes": profiles, "verifications_metier": business, "classements_produits": rankings,
            "evolution_mensuelle": {
                "mois": timeline,
                "note": "Le dernier mois incomplet est signalé; sa variation n'est pas comparable "
                "à une variation entre deux mois complets. Un mois absent est représenté par zéro; "
                "la variation en pourcentage reste nulle au sens SQL si le dénominateur est zéro ou absent.",
            },
            "tableaux_croises": pivots, "referentiels_jointures": joins, "analyse_textuelle": text,
            "comparaison_udf": benchmark, "plans_physiques": plans, "temps_secondes": timings,
            "controles_qualite": quality, "avertissements": warnings,
        }
    finally:
        clean.unpersist(blocking=True)


def main():
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    eda = json.loads((RESULTS / "eda_report.json").read_text(encoding="utf-8"))
    baseline = json.loads((RESULTS / "preprocessing_report.json").read_text(encoding="utf-8"))
    spark = (SparkSession.builder.appName("RetailIntelligenceDataFrameAnalysis").master("local[2]")
             .config("spark.sql.shuffle.partitions", "50")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        start = perf_counter()
        report = run(spark, eda, baseline)
        report["temps_secondes"]["total"] = round(perf_counter() - start, 3)
        path = RESULTS / "dataframe_analysis_report.json"
        path.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
        print(f"Rapport enregistré : {path}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
