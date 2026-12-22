"""Indicateurs commerciaux Spark SQL sur les exports Parquet validés."""

import json
import os
import sys
from decimal import Decimal
from pathlib import Path
from time import perf_counter

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results"
TABLES = {
    "transactions_clean": "df_clean",
    "sales": "df_sales",
    "returns": "df_returns",
    "other_transactions": "df_other",
}


def reference(name):
    return json.loads((RESULTS / f"{name}_report.json").read_text(encoding="utf-8"))


def analyse(spark):
    start = perf_counter()
    times = {}
    checks = {}
    report = {
        "spark": {
            "version": spark.version,
            "master": spark.sparkContext.master,
            "sql_shuffle_partitions": int(
                spark.conf.get("spark.sql.shuffle.partitions")
            ),
        },
        "definitions": [
            "Net commercial = ventes positives + annulations et retours signés. Les autres lignes sont exclues.",
            "Commandes = factures distinctes de sales. Panier = ventes positives / commandes, anonymes inclus.",
            "Les classements et séries utilisent sales. Les clients actifs sont classés par fréquence puis montant.",
            "Montants décimaux en GBP. Décembre 2011 est incomplet (jusqu’au 9 inclus).",
        ],
        "temps_secondes": times,
        "controles_qualite": checks,
    }
    for name in (*TABLES, "customers", "products"):
        path = ROOT / "data" / "processed" / name
        spark.read.parquet(path.as_uri()).createOrReplaceTempView(name)
    times["ouverture_vues"] = round(perf_counter() - start, 3)

    def query(key, sql, limit=10):
        # Matérialiser une fois pour le JSON et réutiliser le résultat pour show().
        t = perf_counter()
        frame = spark.sql(sql).cache()
        try:
            rows = [row.asDict() for row in frame.collect()]
            times[key] = round(perf_counter() - t, 3)
            print(f"\n{key.replace('_', ' ').upper()} ({times[key]} s)", flush=True)
            frame.show(limit, truncate=32)
            report[key] = rows
            return rows
        finally:
            frame.unpersist()

    print("Décembre 2011 incomplet : données jusqu'au 9 inclus.", flush=True)
    totals = query(
        "perimetres",
        " UNION ALL ".join(
            f"SELECT '{name}' AS vue, COUNT(*) lignes, SUM(quantity) quantite, SUM(amount) montant FROM {name}"
            for name in TABLES
        ),
    )
    clean, sales, returns, other = (
        next(r for r in totals if r["vue"] == name) for name in TABLES
    )
    checks["retours_signes"] = returns["montant"] == Decimal(
        reference("dataframe_analysis")["dataframes"]["df_returns"]["montant"]
    )
    query(
        "hors_ventes",
        """
        SELECT transaction_type, COUNT(*) lignes, SUM(amount) montant_signe
        FROM (SELECT transaction_type, amount FROM returns UNION ALL
              SELECT transaction_type, amount FROM other_transactions) t
        GROUP BY transaction_type ORDER BY transaction_type
    """,
    )
    kpi = query(
        "indicateurs",
        """
        WITH achats AS (
            SELECT SUM(amount) ventes, COUNT(DISTINCT invoice) commandes,
                   COUNT(DISTINCT customer_id) acheteurs,
                   SUM(CASE WHEN customer_id IS NULL THEN amount ELSE 0 END) anonymes,
                   COUNT_IF(customer_id IS NULL) lignes_anonymes,
                   COUNT_IF(amount IS NULL OR amount <= 0 OR invoice IS NULL
                            OR transaction_type <> 'sale') anomalies
            FROM sales
        ), avoirs AS (SELECT SUM(amount) retours_signes FROM returns)
        SELECT ventes, retours_signes, ventes + retours_signes net_commercial,
               commandes, acheteurs, ROUND(ventes / commandes, 3) panier_moyen,
               anonymes, lignes_anonymes, anomalies FROM achats CROSS JOIN avoirs
    """,
    )[0]
    # Agréger avant la jointure et conserver les codes sans libellé fiable.
    for metric in ("quantite", "montant"):
        query(
            "top_10_" + metric,
            f"""
            WITH classement AS (
                SELECT stock_code, SUM(quantity) quantite, SUM(amount) montant
                FROM sales GROUP BY stock_code ORDER BY {metric} DESC, stock_code LIMIT 10
            )
            SELECT stock_code, catalog_description, quantite, montant
            FROM classement LEFT JOIN products USING (stock_code)
            ORDER BY {metric} DESC, stock_code
        """,
        )
    months = query(
        "evolution_mensuelle",
        """
        WITH mensuel AS (
            SELECT year_month mois, COUNT(*) lignes, COUNT(DISTINCT invoice) commandes,
                   SUM(amount) ventes, MAX(transaction_date) dernier_jour
            FROM sales GROUP BY year_month
        ), historique AS (
            SELECT *, LAG(ventes) OVER (ORDER BY mois) precedent FROM mensuel
        )
        SELECT mois, lignes, commandes, ventes, precedent, ventes - precedent variation,
               ROUND((ventes - precedent) * 100 / NULLIF(precedent, 0), 2) variation_pct,
               dernier_jour, mois = '2011-12' incomplet FROM historique ORDER BY mois
    """,
        30,
    )
    countries = query(
        "ventes_par_pays",
        """
        SELECT country, COUNT(DISTINCT invoice) commandes, SUM(quantity) quantite,
               SUM(amount) ventes FROM sales GROUP BY country ORDER BY ventes DESC, country
    """,
        50,
    )
    ranks = query(
        "top_5_par_pays",
        """
        WITH produits AS (
            SELECT country, stock_code, SUM(quantity) quantite, SUM(amount) montant
            FROM sales GROUP BY country, stock_code
        )
        SELECT * FROM (
            SELECT *, ROW_NUMBER() OVER (
                PARTITION BY country ORDER BY quantite DESC, stock_code
            ) position_pays FROM produits
        ) t WHERE position_pays <= 5 ORDER BY country, position_pays
    """,
        15,
    )
    query(
        "clients_actifs",
        """
        SELECT customer_id, COUNT(DISTINCT invoice) commandes, SUM(amount) ventes,
               ROUND(SUM(amount) / COUNT(DISTINCT invoice), 3) panier,
               COUNT(DISTINCT stock_code) produits, MAX(transaction_date) dernier_achat
        FROM sales JOIN customers USING (customer_id)
        GROUP BY customer_id HAVING COUNT(DISTINCT invoice) >= 2
        ORDER BY commandes DESC, ventes DESC, customer_id LIMIT 10
    """,
    )
    audit = query(
        "audit",
        """
        SELECT (SELECT COUNT(*) - COUNT(DISTINCT customer_id) FROM customers) erreurs_clients,
               (SELECT COUNT(*) - COUNT(DISTINCT stock_code) FROM products) erreurs_produits,
               (SELECT COUNT(*) FROM sales LEFT ANTI JOIN customers USING (customer_id)
                WHERE customer_id IS NOT NULL) inconnus,
               (SELECT COUNT(*) FROM returns WHERE transaction_type NOT IN ('return','cancellation')) hors_retours,
               (SELECT COUNT(*) FROM other_transactions
                WHERE transaction_type NOT IN ('invalid','adjustment','zero_price')) hors_autres
    """,
    )[0]
    checks["integrite"] = not any(audit.values()) and kpi["anomalies"] == 0
    checks["partition"] = all(
        clean[k] == sum(row[k] for row in totals[1:])
        for k in ("lignes", "montant", "quantite")
    )
    checks["net"] = kpi["net_commercial"] == clean["montant"] - other["montant"]
    checks["pays"] = sum(row["ventes"] for row in countries) == sales["montant"]
    checks["mois"] = sum(row["ventes"] for row in months) == sales["montant"]
    df = reference("dataframe_analysis")
    for row in totals:
        expected = df["dataframes"][TABLES[row["vue"]]]
        checks["dataframes_" + row["vue"]] = all(
            row[k] == Decimal(expected[k]) for k in ("lignes", "montant", "quantite")
        )
    checks["anonymes"] = (
        sales["montant"] - kpi["anonymes"]
        == Decimal(df["dataframes"]["df_rfm"]["montant"])
        and sales["lignes"] - kpi["lignes_anonymes"]
        == df["dataframes"]["df_rfm"]["lignes"]
    )
    checks["dataframes_mois"] = [
        (r["mois"], r["lignes"], str(r["ventes"]), str(r["precedent"])) for r in months
    ] == [
        (
            r["year_month"],
            r["lignes"],
            str(r["montant_ventes_positives"]),
            str(r["montant_mois_precedent"]),
        )
        for r in df["evolution_mensuelle"]["mois"]
    ]
    checks["dataframes_classement"] = [
        (r["country"], r["stock_code"], r["position_pays"], r["quantite"], r["montant"])
        for r in ranks
    ] == [
        (
            r["country"],
            r["stock_code"],
            r["row_number"],
            r["quantite"],
            Decimal(r["montant_ventes_positives"]),
        )
        for r in df["classements_produits"]["top_5_par_pays"]
    ]

    # Le RDD précède la déduplication. Rapprocher les deux étapes à périmètre égal.
    rdd = reference("rdd_analysis")
    stages = reference("preprocessing")["etapes"]
    raw = {
        "lignes": rdd["transactions"],
        "montant_signe": rdd["statistiques"]["montant_brut_signe"],
        "quantite_signee": rdd["statistiques"]["quantite_signee_totale"],
    }
    checks["rdd_source"] = all(stages["source_typee"][k] == v for k, v in raw.items())
    checks["apres_deduplication"] = stages["deduplication_exacte"] == {
        "lignes": clean["lignes"],
        "montant_signe": str(clean["montant"]),
        "quantite_signee": clean["quantite"],
    }
    report["comparaison_rdd"] = {
        "brut": raw,
        "lignes_retirees": raw["lignes"] - clean["lignes"],
        "montant_retire": Decimal(raw["montant_signe"]) - clean["montant"],
    }
    times["total_hors_demarrage_et_export"] = round(perf_counter() - start, 3)
    print("Contrôles :", checks, flush=True)
    if not all(checks.values()):
        raise ValueError(
            "Échec des contrôles : " + ", ".join(k for k, v in checks.items() if not v)
        )
    return report


def main():
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    spark = (
        SparkSession.builder.appName("RetailIntelligenceSparkSQL")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "50")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    try:
        report = analyse(spark)
        path = RESULTS / "spark_sql_report.json"
        # Les Decimal sont sérialisés en chaînes pour préserver les millièmes.
        path.write_text(
            json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n",
            encoding="utf-8",
        )
        print("Rapport enregistré :", path)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
