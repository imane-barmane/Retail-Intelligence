"""Prépare en mémoire les transactions Online Retail II et vérifie leur conservation."""

import json
import os
import sys
from decimal import Decimal
from time import perf_counter

from exploration import (
    COLUMNS,
    RESULTS,
    SOURCE,
    count_if,
    present,
    records,
    typed_projection,
)
from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

EXPECTED_ROWS = 1_067_371
RENAMES = dict(zip(COLUMNS, (
    "invoice", "stock_code", "description", "quantity", "invoice_date",
    "unit_price", "customer_id", "country",
)))
ADJUSTMENT_CODES = (
    "POST", "DOT", "C2", "D", "M", "BANK CHARGES", "AMAZONFEE",
    "ADJUST", "ADJUST2", "B", "CRUK", "S",
)
CATEGORIES = ("sale", "cancellation", "return", "adjustment", "zero_price", "invalid")


def snapshot(frame, quantity="quantity", price="unit_price", extra=()):
    return frame.agg(
        F.count("*").alias("lignes"),
        F.sum(quantity).alias("quantite_signee"),
        F.sum(F.col(quantity) * F.col(price)).alias("montant_signe"),
        *extra,
    ).first().asDict()


def duplicate_diagnostics(raw):
    groups = raw.groupBy(*COLUMNS).count().filter(F.col("count") > 1)
    totals = groups.agg(
        F.count("*").alias("groupes"),
        F.sum(F.col("count") - 1).alias("lignes_excedentaires"),
    ).first().asDict()
    examples = records(groups.orderBy(F.desc("count"), *COLUMNS).limit(8))
    return totals, examples


def normalize(frame):
    for source, target in RENAMES.items():
        frame = frame.withColumnRenamed(source, target)
    # Les identifiants sources restent accessibles si la casse ou les espaces changent.
    for name in ("invoice", "stock_code", "customer_id"):
        frame = frame.withColumn(f"{name}_source", F.col(name))
        key = F.trim(name)
        if name != "customer_id":
            key = F.upper(key)
        frame = frame.withColumn(name, F.when(F.length(key) > 0, key))
    return frame.withColumn("country", F.trim("country"))


def description_reference(frame):
    variants = (
        frame.filter(present(F.col("description")) & F.col("stock_code").isNotNull())
        .select("stock_code", F.trim("description").alias("reference_description"))
        .groupBy("stock_code", "reference_description").agg(F.count("*").alias("frequency"))
    )
    by_product = Window.partitionBy("stock_code")
    ranked = (
        variants.withColumn("observations", F.sum("frequency").over(by_product))
        .withColumn("variants", F.count("*").over(by_product))
        .withColumn("rank", F.row_number().over(
            by_product.orderBy(F.desc("frequency"), F.asc("reference_description"))
        )).filter(F.col("rank") == 1)
    )
    # Une majorité stricte et répétée limite les imputations ambiguës.
    return ranked.withColumn(
        "reliable", (F.col("frequency") >= 2) & (2 * F.col("frequency") > F.col("observations"))
    )


def complete_descriptions(frame, reference):
    missing = ~present(F.col("description"))
    reliable = reference.filter("reliable").select("stock_code", "reference_description")
    joined = frame.join(reliable, on="stock_code", how="left")
    return (
        joined.withColumn("description_status",
                          F.when(~missing, "original")
                          .when(F.col("reference_description").isNotNull(), "imputed")
                          .otherwise("unknown"))
        .withColumn("description", F.when(missing, F.col("reference_description"))
                    .otherwise(F.col("description")))
        .drop("reference_description")
        .fillna({"description": "UNKNOWN"})
    )


def classify(frame):
    quantity, price = F.col("quantity"), F.col("unit_price")
    code = F.col("stock_code")
    displayed_description = F.lower(F.trim("description"))
    original_description = F.when(F.col("description_status") == "original", displayed_description)
    operational_description = original_description.rlike(
        r"^(postage|dotcom postage|carriage|bank charges|amazon fee|manual|discount|samples"
        r"|cruk commission)$|^adjust(?:ment| bad debt)\b|^dotcomgiftshop gift voucher\b"
    )
    flagged = (
        frame.withColumn("is_cancellation", F.when(F.col("invoice").startswith("C"), True).otherwise(False))
        .withColumn("is_negative_quantity", F.when(quantity < 0, True).otherwise(False))
        .withColumn("is_zero_quantity", F.when(quantity == 0, True).otherwise(False))
        .withColumn("is_missing_quantity", F.when(quantity.isNull(), True).otherwise(False))
        .withColumn("is_negative_price", F.when(price < 0, True).otherwise(False))
        .withColumn("is_zero_price", F.when(price == 0, True).otherwise(False))
        .withColumn("is_missing_price", F.when(price.isNull(), True).otherwise(False))
        .withColumn("is_adjustment", F.when(
            code.isin(*ADJUSTMENT_CODES) | code.rlike(r"^GIFT_0001_[0-9]+$") | operational_description,
            True
        ).otherwise(False))
        .withColumn("is_unusual_stock_code", F.when(code.isNotNull() & ~code.rlike(
            r"^[0-9]{5}[A-Z]{0,3}$"
        ), True).otherwise(False))
        .withColumn("is_test", F.when(code == "TEST001", True)
                    .when(original_description.rlike(r"^this is a test product\.?$"), True)
                    .otherwise(False))
    )
    incomplete = (
        F.col("invoice").isNull() | code.isNull() | F.col("invoice_date").isNull()
        | F.col("is_missing_quantity") | F.col("is_missing_price")
    )
    return flagged.withColumn(
        "transaction_type",
        F.when(incomplete | F.col("is_test") | F.col("is_zero_quantity"), "invalid")
        .when(F.col("is_cancellation"), "cancellation")
        .when(F.col("is_adjustment"), "adjustment")
        .when(F.col("is_negative_price"), "invalid")
        .when(F.col("is_zero_price"), "zero_price")
        .when(F.col("is_negative_quantity"), "return")
        .otherwise("sale"),
    )


def add_features(frame):
    return (
        frame.withColumn("amount", F.col("quantity") * F.col("unit_price"))
        .withColumn("transaction_date", F.to_date("invoice_date"))
        .withColumn("year", F.year("transaction_date"))
        .withColumn("month", F.month("transaction_date"))
        .withColumn("year_month", F.date_format("transaction_date", "yyyy-MM"))
        .withColumn("day_of_week", F.weekday("transaction_date") + 1)
        .withColumn("is_customer_identified", F.col("customer_id").isNotNull())
    )


def build_views(df_clean):
    transaction_type = F.col("transaction_type")
    df_sales = df_clean.filter(transaction_type == "sale")
    df_returns = df_clean.filter(transaction_type.isin("return", "cancellation"))
    df_other = df_clean.filter(transaction_type.isin("adjustment", "zero_price", "invalid"))
    df_rfm = df_sales.filter(F.col("is_customer_identified"))
    return {"df_clean": df_clean, "df_sales": df_sales, "df_returns": df_returns,
            "df_other": df_other, "df_rfm": df_rfm}


def audit_views(views):
    df_clean, df_sales, df_rfm = (views[name] for name in ("df_clean", "df_sales", "df_rfm"))
    by_category = records(df_clean.groupBy("transaction_type").agg(
        F.count("*").alias("lignes"), F.sum("quantity").alias("quantite_signee"),
        F.sum("amount").alias("montant_signe"),
    ).orderBy("transaction_type"))
    grouped = {item.pop("transaction_type"): item for item in by_category}
    categories = {
        name: grouped.get(name, {"lignes": 0, "quantite_signee": 0, "montant_signe": Decimal(0)})
        for name in CATEGORIES
    }
    profiles = {name: snapshot(frame) for name, frame in views.items()}
    sales_checks = df_sales.agg(
        count_if((F.col("quantity") <= 0) | (F.col("unit_price") <= 0)
                 | F.col("quantity").isNull() | F.col("unit_price").isNull()).alias("non_positives"),
        count_if(~F.col("is_customer_identified")).alias("sans_client"),
        count_if(F.col("is_adjustment") | F.col("is_test") | F.col("is_cancellation"))
        .alias("non_marchandises_ou_annulations"),
        count_if(F.col("is_unusual_stock_code")).alias("codes_inhabituels_conserves"),
    ).first().asDict()
    quality = {
        "categories_autorisees_et_non_nulles": set(grouped).issubset(CATEGORIES),
        "conservation_par_categorie": all(
            sum(item[metric] or 0 for item in categories.values()) == profiles["df_clean"][metric]
            for metric in ("lignes", "quantite_signee", "montant_signe")
        ),
        "conservation_entre_vues": all(
            sum(profiles[name][metric] or 0 for name in ("df_sales", "df_returns", "df_other"))
            == profiles["df_clean"][metric] for metric in ("lignes", "quantite_signee", "montant_signe")
        ),
        "ventes_quantites_et_prix_positifs": sales_checks["non_positives"] == 0,
        "ventes_sans_signaux_non_marchands": sales_checks["non_marchandises_ou_annulations"] == 0,
        "clients_rfm_tous_identifies": df_rfm.filter(~present(F.col("customer_id"))).count() == 0,
        "ventes_sans_client_conservees": sales_checks["sans_client"] > 0 and
        profiles["df_sales"]["lignes"] - profiles["df_rfm"]["lignes"] == sales_checks["sans_client"],
    }
    return categories, profiles, quality, sales_checks


def preprocess(spark, eda):
    times = {}
    persisted = []

    def timed(label, operation):
        start = perf_counter()
        result = operation()
        times[label] = round(perf_counter() - start, 3)
        print(f"{label} : {times[label]:.3f} s", flush=True)
        return result

    def persist(frame):
        persisted.append(frame.persist(StorageLevel.MEMORY_AND_DISK))
        return frame

    try:
        schema = StructType.fromJson(eda["schema"])
        raw_schema = StructType([StructField(name, StringType()) for name in COLUMNS])
        # Même lecture textuelle et même projection typée que dans l'exploration.
        raw = persist(spark.read.schema(raw_schema).options(
            header=True, multiLine=True, quote='"', escape='"', enforceSchema=False,
            mode="FAILFAST", nullValue="\x00", emptyValue="",
        ).csv(SOURCE.as_uri()))
        initial = timed("lecture_et_typage", lambda: snapshot(
            typed_projection(raw, schema), "Quantity", "Price",
            (count_if(F.col("Quantity").isNull() | F.col("Price").isNull()
                      | F.col("InvoiceDate").isNull()).alias("lignes_champs_types_nuls"),)
        ))
        if initial["lignes"] != EXPECTED_ROWS or raw.columns != list(COLUMNS):
            raise ValueError(f"Dimensions source inattendues : {initial['lignes']} × {len(raw.columns)}")
        duplicates, examples = timed("verification_doublons", lambda: duplicate_diagnostics(raw))
        distinct_count = timed("distinct_8_champs", lambda: raw.select(*COLUMNS).distinct().count())
        dedup = persist(typed_projection(raw.dropDuplicates(list(COLUMNS)), schema).select(*COLUMNS))
        dedup_profile = timed("drop_duplicates_8_champs", lambda: snapshot(dedup, "Quantity", "Price"))
        raw.unpersist(blocking=True)

        normalized = persist(normalize(dedup))
        norm_profile = timed("normalisation", lambda: snapshot(normalized, extra=(
            count_if(~present(F.col("description"))).alias("descriptions_manquantes"),
            count_if(F.col("customer_id").isNull()).alias("clients_manquants"),
            *(
                F.countDistinct(key).alias(f"{key}_distinct")
                for key in ("invoice", "stock_code", "customer_id",
                            "invoice_source", "stock_code_source", "customer_id_source")
            ),
        )))
        dedup.unpersist(blocking=True)
        reference = persist(description_reference(normalized))
        reference_summary = timed("referentiel_descriptions", lambda: reference.agg(
            F.count("*").alias("codes"),
            count_if(F.col("variants") > 1).alias("codes_avec_conflit"),
            count_if(F.col("reliable")).alias("codes_correspondance_fiable"),
            count_if(~F.col("reliable")).alias("codes_sans_majorite_repetee"),
        ).first().asDict())
        df_clean = persist(add_features(classify(complete_descriptions(normalized, reference))))
        joined = timed("jointure_descriptions_et_features", lambda: snapshot(df_clean, extra=(
            count_if(F.col("description_status") == "imputed").alias("descriptions_completees"),
            count_if(F.col("description_status") == "unknown").alias("descriptions_inconnues"),
            count_if(F.col("description_status") == "original").alias("descriptions_originales"),
            count_if(F.col("description").isNull()).alias("descriptions_finales_nulles"),
            *(count_if(F.col(flag)).alias(flag) for flag in (
                "is_cancellation", "is_negative_quantity", "is_zero_quantity", "is_missing_quantity",
                "is_negative_price", "is_zero_price", "is_missing_price", "is_adjustment",
                "is_unusual_stock_code", "is_test",
            )),
        )))
        normalized.unpersist(blocking=True)
        reference.unpersist(blocking=True)

        views = build_views(df_clean)
        category, profiles, controls, sales_checks = timed("audit_vues_et_categories", lambda: audit_views(views))
        metrics = ("lignes", "quantite_signee", "montant_signe")
        stages = {
            "source_typee": initial, "deduplication_exacte": dedup_profile,
            "normalisation": norm_profile, "jointure_et_features": joined,
            "final_df_clean": profiles["df_clean"],
        }
        impacts = {
            name: {key: current[key] - previous[key] for key in metrics}
            for name, previous, current in zip(list(stages)[1:], stages.values(), list(stages.values())[1:])
        }
        expected = eda["doublons_exacts"]
        controls.update({
            "source_concorde_eda": initial["lignes"] == eda["dimensions"]["lignes"]
            and initial["montant_signe"] == Decimal(eda["commercial_preliminaire"]["indicateurs_globaux"]["montant_brut_signe"])
            and initial["quantite_signee"] == eda["commercial_preliminaire"]["indicateurs_globaux"]["quantite_signee"],
            "doublons_concordent_eda": all(duplicates[key] == expected[key] for key in duplicates),
            "champs_types_obligatoires_valides": initial["lignes_champs_types_nuls"] == 0,
            "distinct_et_drop_duplicates_concordent": distinct_count == dedup_profile["lignes"]
            == initial["lignes"] - duplicates["lignes_excedentaires"],
            "normalisation_sans_perte_de_lignes_quantites_montants": all(
                norm_profile[key] == dedup_profile[key] for key in metrics
            ),
            "jointure_sans_multiplication_ni_variation": all(
                joined[key] == norm_profile[key] for key in metrics
            ),
            "descriptions_comptabilisees": joined["descriptions_completees"] + joined["descriptions_inconnues"]
            == norm_profile["descriptions_manquantes"] and joined["descriptions_finales_nulles"] == 0
            and joined["descriptions_originales"] + norm_profile["descriptions_manquantes"] == joined["lignes"],
            "features_sans_perte_de_lignes_quantites_montants": all(
                profiles["df_clean"][key] == joined[key] for key in metrics
            ),
        })
        if not all(controls.values()):
            raise ValueError(f"Contrôles qualité en échec : {[key for key, ok in controls.items() if not ok]}")
        rules = {
            "identifiants": "Chaînes conservées en colonnes *_source. Espaces extérieurs retirés; "
            "factures et produits mis en majuscules. Clients manquants laissés à null.",
            "doublons": "Une occurrence est conservée par combinaison exacte des huit champs CSV, "
            "avant normalisation. Sans identifiant de ligne, des achats répétés peuvent être identiques.",
            "description": "Mode par code normalisé après déduplication, avec départage lexicographique. "
            "Imputation seulement si au moins deux occurrences et majorité stricte. Sinon UNKNOWN.",
            "priorite_categories": [
                "invalid : champ obligatoire absent, test explicite ou quantité zéro",
                "cancellation : facture préfixée par C",
                "adjustment : frais, remises, ajustements, échantillons ou bons cadeaux identifiés",
                "invalid : prix négatif sans motif précédent",
                "zero_price : prix égal à zéro",
                "return : quantité négative après application des règles précédentes",
                "sale : quantité et prix positifs, sans motif précédent",
            ],
            "codes_non_marchands": ADJUSTMENT_CODES,
            "autres_signaux_non_marchands": "Bons GIFT_0001_<montant> et descriptions source explicites "
            "de frais, ajustements, échantillons ou bons cadeaux. TEST001 et libellé explicite de test "
            "classés invalid. Un code inhabituel seul ne change pas la catégorie.",
            "justification_codes": "Exemples EDA : POST/DOT (port), C2 (transport), D (remise), M (manuel), "
            "B (créance douteuse), CRUK (commission), S (échantillons), codes DCGS (marchandises).",
            "dates": "Calendrier de la session UTC, horaires CSV sans offset. Jour ISO : 1 lundi à 7 dimanche.",
            "montants": "Quantité × prix en Decimal signé. Les ventes positives et les autres catégories "
            "sont mesurées séparément, avant toute définition de chiffre d'affaires net.",
        }
        return {
            "spark": {"version": spark.version, "master": spark.sparkContext.master, "sql_shuffle_partitions": 50},
            "regles_metier": rules,
            "dimensions": {"source": [initial["lignes"], len(COLUMNS)],
                           "df_clean": [joined["lignes"], len(df_clean.columns)]},
            "etapes": stages, "impacts_par_operation": impacts,
            "doublons": {**duplicates, "distinct_lignes": distinct_count,
                         "drop_duplicates_lignes": dedup_profile["lignes"], "exemples": examples},
            "descriptions": {**reference_summary, "manquantes_avant_jointure": norm_profile["descriptions_manquantes"],
                             "completees": joined["descriptions_completees"], "inconnues": joined["descriptions_inconnues"]},
            "categories": category, "dataframes": profiles, "details_ventes": sales_checks,
            "controles_qualite": controls, "schema_final": df_clean.schema.jsonValue(),
            "temps_secondes": times,
            "avertissements": [],
        }
    finally:
        for frame in reversed(persisted):
            frame.unpersist(blocking=True)


def main():
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    eda = json.loads((RESULTS / "eda_report.json").read_text(encoding="utf-8"))
    spark = (SparkSession.builder.appName("RetailIntelligencePreprocessing")
             .master("local[2]").config("spark.sql.shuffle.partitions", "50")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        start = perf_counter()
        report = preprocess(spark, eda)
        report["temps_secondes"]["total"] = round(perf_counter() - start, 3)
        path = RESULTS / "preprocessing_report.json"
        path.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
        print(f"Rapport enregistré : {path}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
