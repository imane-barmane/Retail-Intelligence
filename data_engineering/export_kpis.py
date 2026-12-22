"""Export historique du Dashboard, sans session JDBC ni source streaming."""

import json
import os
import sys
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import SparkSession

if __package__:
    from . import mysql_integration as bi
    from . import spark_sql
else:
    import mysql_integration as bi
    import spark_sql

DEST = spark_sql.ROOT / "data" / "analytics"
KEYS = {
    "sales_summary": ("id",),
    "monthly_sales": ("mois",),
    "country_sales": ("country",),
    "product_sales": ("stock_code",),
    "top_products_by_country": ("country", "position_pays"),
    "top_customers": ("customer_id",),
}


def build(spark):
    # Une seule exécution des requêtes validées pour les six sorties.
    report = spark_sql.analyse(spark)
    frames = bi.build(spark, report)
    frames["top_products_by_country"] = spark.createDataFrame(
        report["top_5_par_pays"],
        "country string, stock_code string, quantite bigint, montant decimal(24,3), position_pays bigint",
    )
    frames["top_customers"] = spark.createDataFrame(
        report["clients_actifs"],
        "customer_id string, commandes bigint, ventes decimal(24,3), panier decimal(24,3), produits bigint, dernier_achat date",
    )
    return {name: frames[name] for name in KEYS}


def check_rows(name, rows):
    keys = {tuple(row[k] for k in KEYS[name]) for row in rows}
    bi.require(
        rows and len(keys) == len(rows) and all(None not in k for k in keys),
        f"Clé absente ou dupliquée : {name}",
    )


def check_local(path, expected):
    # Contrôler le codec physique de chaque colonne, puis les deux lecteurs indépendamment de Spark.
    files = list(path.glob("*.parquet"))
    bi.require(bool(files), f"Parquet absent : {path}")
    for file in files:
        meta = pq.read_metadata(file)
        bi.require(
            all(
                meta.row_group(i).column(j).compression == "SNAPPY"
                for i in range(meta.num_row_groups)
                for j in range(meta.num_columns)
            ),
            f"Compression incorrecte : {file}",
        )
    arrow = pq.read_table(path)
    pandas = pd.read_parquet(path, engine="pyarrow", dtype_backend="pyarrow")
    bi.require(
        arrow.num_rows == len(expected)
        and arrow.equals(pa.Table.from_pandas(pandas, preserve_index=False)),
        f"Lecture Pandas incorrecte : {path.name}",
    )
    for field in arrow.schema:
        if pa.types.is_decimal(field.type):
            bi.require(
                all(isinstance(v, Decimal) for v in pandas[field.name].dropna()),
                f"Décimales perdues : {field.name}",
            )
    return {f.name: str(f.type) for f in arrow.schema}


def validate(spark, name, source, path):
    frame = spark.read.parquet(path.as_uri())
    bi.require(frame.dtypes == source.dtypes, f"Schéma différent : {name}")
    keys = KEYS[name]
    expected = [r.asDict() for r in source.orderBy(*keys).collect()]
    check_rows(name, expected)
    rows = [r.asDict() for r in frame.orderBy(*keys).collect()]
    bi.require(rows == expected, f"Écart entre source et relecture : {name}")
    arrow_types = check_local(path, expected)
    # Comparaison complète avec le rapport historique, sans arrondi en float.
    if name == "sales_summary":
        reference = spark_sql.reference("spark_sql")["indicateurs"]
        values = [
            {
                k: str(v) if isinstance(v, Decimal) else v
                for k, v in row.items()
                if k != "id"
            }
            for row in rows
        ]
        bi.require(values == reference, "Indicateurs différents du rapport validé")
    print(f"\n{name} : {len(rows)} lignes, Spark / Pandas / PyArrow OK", flush=True)
    order = {
        "top_customers": "commandes DESC, ventes DESC, customer_id",
        "product_sales": "montant DESC, stock_code",
        "country_sales": "ventes DESC, country",
    }
    frame.createOrReplaceTempView("export_" + name)
    spark.sql(
        f"SELECT * FROM export_{name} ORDER BY {order.get(name, ', '.join(keys))}"
    ).show(25 if name == "monthly_sales" else 10, truncate=False)
    return frame, {
        "lignes": len(rows),
        "cle": keys,
        "schema_spark": dict(frame.dtypes),
        "schema_arrow": arrow_types,
        "egalite_source": True,
        "pandas_pyarrow": True,
        "sommes_gbp": {
            k: sum(r[k] for r in rows)
            for k in ("ventes", "montant")
            if k in frame.columns
        },
    }


def export(spark):
    start = perf_counter()
    frames = build(spark)
    tables = {}
    readback = {}
    DEST.mkdir(exist_ok=True)
    # Ne publier les nouveaux répertoires qu'après tous les contrôles.
    # Une réexécution vérifie les sorties déjà présentes, sans les remplacer.
    with TemporaryDirectory(dir=DEST.parent, prefix=".kpi-") as tmp:
        stage = Path(tmp)
        for name, source in frames.items():
            path = DEST / name
            if not path.exists():
                path = stage / name
                source.coalesce(1).write.option("compression", "snappy").parquet(
                    path.as_uri()
                )
            readback[name], tables[name] = validate(spark, name, source, path)
        readback["products"] = spark.table("products")
        totals = bi.analytics(spark, readback)
        summary = readback["sales_summary"].first().asDict()
        report = {
            "source": "data/processed",
            "perimetre": "historique uniquement",
            "avertissement": "Décembre 2011 incomplet, jusqu'au 9 inclus.",
            "versions": {
                "spark": spark.version,
                "pandas": pd.__version__,
                "pyarrow": pa.__version__,
            },
            "compression": "SNAPPY",
            "tables": tables,
            "indicateurs": summary,
            "rapprochement_produits": totals,
            "temps_secondes": round(perf_counter() - start, 3),
        }
        for name in KEYS:
            if (stage / name).exists():
                (stage / name).rename(DEST / name)
    target = spark_sql.RESULTS / "kpi_export_report.json"
    target.write_text(
        json.dumps(report, indent=2, ensure_ascii=False, default=str) + "\n",
        encoding="utf-8",
    )
    print(report["avertissement"], target, flush=True)


def main():
    os.environ["PYSPARK_PYTHON"] = os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    spark = (
        SparkSession.builder.appName("RetailIntelligenceKPI")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "50")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    try:
        export(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
