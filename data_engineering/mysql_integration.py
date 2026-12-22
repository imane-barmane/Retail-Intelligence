"""Chargement initial et reprise sans suppression de la couche décisionnelle."""

import argparse
import json
import os
import sys
import warnings
from contextlib import closing
from getpass import GetPassWarning, getpass
from time import perf_counter

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

if __package__:
    from . import spark_sql, test_jdbc
else:
    import spark_sql
    import test_jdbc

MARK = "retail_intelligence_v1"
M = "decimal(24,3)"
B = "bigint"
# La première colonne de chaque table est sa clé primaire.
SCHEMA = {
    "customers": {"customer_id": "varchar(64)"},
    "products": {"stock_code": "varchar(64)", "catalog_description": "varchar(512)"},
    "sales_summary": {
        "id": B,
        "ventes": M,
        "retours_signes": M,
        "net_commercial": M,
        "commandes": B,
        "acheteurs": B,
        "panier_moyen": M,
        "anonymes": M,
        "lignes_anonymes": B,
        "anomalies": B,
    },
    "monthly_sales": {
        "mois": "varchar(7)",
        "lignes": B,
        "commandes": B,
        "ventes": M,
        "precedent": M,
        "variation": M,
        "variation_pct": "decimal(24,2)",
        "dernier_jour": "date",
        "incomplet": B,
    },
    "country_sales": {
        "country": "varchar(128)",
        "commandes": B,
        "quantite": B,
        "ventes": M,
    },
    "product_sales": {"stock_code": "varchar(64)", "quantite": B, "montant": M},
}
OPTIONAL = {"catalog_description", "precedent", "variation", "variation_pct"}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def ddl(name):
    cols = [
        f"`{k}` {v} " + ("NULL" if k in OPTIONAL else "NOT NULL")
        for k, v in SCHEMA[name].items()
    ]
    cols.append(f"PRIMARY KEY (`{next(iter(SCHEMA[name]))}`)")
    return (
        f"CREATE TABLE `{name}` ({', '.join(cols)}) ENGINE=InnoDB "
        f"DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='{MARK}'"
    )


def spark_type(sql):
    return "string" if sql.startswith("varchar") else sql


def build(spark, report=None):
    # analyse enregistre les six vues Parquet et contrôle les références RDD et DataFrames.
    if report is None:
        report = spark_sql.analyse(spark)
    frames = {name: spark.table(name) for name in ("customers", "products")}
    for name, key in (
        ("sales_summary", "indicateurs"),
        ("monthly_sales", "evolution_mensuelle"),
        ("country_sales", "ventes_par_pays"),
    ):
        rows = [dict(row) for row in report[key]]
        if name == "sales_summary":
            rows[0]["id"] = 1
        if name == "monthly_sales":
            for row in rows:
                row["incomplet"] = int(row["incomplet"])
        # Schéma explicite pour éviter toute conversion des Decimal en flottants.
        schema = ", ".join(f"{k} {spark_type(v)}" for k, v in SCHEMA[name].items())
        frames[name] = spark.createDataFrame(rows, schema)
    # Même agrégation que le top produits, sans limitation aux dix premiers.
    frames["product_sales"] = spark.sql("""
        SELECT stock_code, SUM(quantity) quantite, CAST(SUM(amount) AS DECIMAL(24,3)) montant
        FROM sales GROUP BY stock_code
    """)
    return frames


def inspect_frame(name, frame):
    fields = SCHEMA[name]
    key = next(iter(fields))
    require(
        frame.dtypes == [(k, spark_type(v)) for k, v in fields.items()],
        f"Schéma incorrect : {name}",
    )
    invalid = F.lit(False)
    totals = []
    for k, v in fields.items():
        if k not in OPTIONAL:
            invalid = invalid | F.col(k).isNull()
        if v.startswith("varchar"):
            invalid = invalid | (F.length(k) > int(v[8:-1]))
        if v == M:
            totals.append(F.sum(k).alias(k))
    stats = (
        frame.agg(
            F.count("*").alias("lignes"),
            F.countDistinct(key).alias("cles"),
            F.count_if(invalid).alias("invalides"),
            *totals,
        )
        .first()
        .asDict()
    )
    require(
        stats["lignes"] == stats["cles"] > 0 and not stats["invalides"],
        f"Clés ou valeurs invalides : {name}",
    )
    return stats


def compare(name, expected, actual, stats):
    observed = inspect_frame(name, actual)
    require(observed == stats, f"Effectifs ou sommes différents : {name}")
    # À effectifs égaux, la différence multiensemble vide garantit l'égalité ligne à ligne.
    require(expected.exceptAll(actual).isEmpty(), f"Contenu différent : {name}")
    return observed


def analytics(spark, frames):
    for name, frame in frames.items():
        frame.createOrReplaceTempView("bi_" + name)
    joined = spark.sql("""
        SELECT COUNT(*) produits, COUNT(p.stock_code) references_trouvees,
               SUM(s.montant) ventes, SUM(s.quantite) quantite
        FROM bi_product_sales s LEFT JOIN bi_products p USING (stock_code)
    """)
    joined.show()
    row = joined.first()
    summary = frames["sales_summary"].first()
    require(
        row.produits == row.references_trouvees and row.ventes == summary.ventes,
        "Rapprochement produits incorrect",
    )
    periods = spark.sql("""
        SELECT m.mois, m.ventes, m.incomplet, ROUND(100 * m.ventes / s.ventes, 3) part_pct
        FROM bi_monthly_sales m CROSS JOIN bi_sales_summary s ORDER BY m.mois
    """)
    periods.show(30)
    for name in ("monthly_sales", "country_sales"):
        require(
            frames[name].agg(F.sum("ventes")).first()[0] == summary.ventes,
            f"Total incorrect : {name}",
        )
    return row.asDict()


def check_metadata(name, rows):
    expected = [
        (
            k,
            v,
            "YES" if k in OPTIONAL else "NO",
            "PRI" if i == 0 else "",
            MARK,
            "InnoDB",
        )
        for i, (k, v) in enumerate(SCHEMA[name].items())
    ]
    require(rows == expected, f"Table étrangère ou incompatible : {name}")


def metadata(stmt, name):
    # Les noms proviennent exclusivement du contrat SCHEMA.
    sql = f"""SELECT c.column_name,c.column_type,c.is_nullable,c.column_key,t.table_comment,t.engine
        FROM information_schema.columns c JOIN information_schema.tables t
        USING (table_schema,table_name)
        WHERE c.table_schema=DATABASE() AND c.table_name='{name}' ORDER BY c.ordinal_position"""
    with closing(stmt.executeQuery(sql)) as rs:
        rows = []
        while rs.next():
            rows.append(tuple(rs.getString(i) for i in range(1, 7)))
    if rows:
        check_metadata(name, rows)
    return bool(rows)


def action(exists, populated, mode):
    if not exists:
        require(mode != "verify", "Table absente en vérification")
        return "creer"
    require(mode != "init", "Table déjà présente. Utiliser --resume ou --verify.")
    if populated:
        return "verifier"
    require(mode != "verify", "Table vide en vérification")
    return "remplir"


def load(spark, frames, tables, password, mode):
    options = {
        "url": test_jdbc.URL,
        "user": test_jdbc.USER,
        "password": password,
        "driver": test_jdbc.DRIVER,
    }
    jvm = spark.sparkContext._jvm
    props = jvm.java.util.Properties()
    props.setProperty("user", test_jdbc.USER)
    props.setProperty("password", password)
    loader = jvm.java.lang.Thread.currentThread().getContextClassLoader()
    driver = loader.loadClass(test_jdbc.DRIVER).newInstance()
    actual = {}

    def read(name):
        start = perf_counter()
        df = spark.read.format("jdbc").options(**options, dbtable=name).load().cache()
        df.count()
        tables[name]["lecture_s"] = round(perf_counter() - start, 4)
        tables[name]["mysql"] = compare(name, frames[name], df, tables[name]["source"])
        actual[name] = df

    with (
        closing(driver.connect(test_jdbc.URL, props)) as conn,
        closing(conn.createStatement()) as stmt,
    ):
        # Précontrôle global avant le premier CREATE ou INSERT.
        for name in SCHEMA:
            exists = metadata(stmt, name)
            populated = False
            if exists:
                with closing(
                    stmt.executeQuery(f"SELECT 1 FROM `{name}` LIMIT 1")
                ) as rs:
                    populated = rs.next()
            plan = action(exists, populated, mode)
            tables[name].update(action=plan, ecriture_s=0)
            if plan == "verifier":
                read(name)
        for name in SCHEMA:
            plan = tables[name]["action"]
            if plan == "verifier":
                continue
            print(f"Chargement de {name}", flush=True)
            if plan == "creer":
                stmt.executeUpdate(ddl(name))
                require(metadata(stmt, name), f"Création non vérifiée : {name}")
            start = perf_counter()
            # Une partition pour une transaction JDBC par petite table InnoDB.
            (
                frames[name]
                .coalesce(1)
                .write.format("jdbc")
                .options(**options, dbtable=name)
                .mode("append")
                .save()
            )
            tables[name]["ecriture_s"] = round(perf_counter() - start, 4)
            read(name)
    return actual


def run(spark, mode, password):
    frames = build(spark)
    tables = {}
    for name in SCHEMA:
        frames[name].cache()
        tables[name] = {"source": inspect_frame(name, frames[name])}
    result = {
        "mode": mode,
        "tables": tables,
        "spark": spark.version,
        "avertissement": "Décembre 2011 incomplet, données jusqu’au 9 inclus.",
    }
    actual = (
        frames if mode == "offline" else load(spark, frames, tables, password, mode)
    )
    for name, frame in actual.items():
        print(name, tables[name])
        frame.orderBy(next(iter(SCHEMA[name]))).show(5, truncate=32)
    result["jointure_produits"] = analytics(spark, actual)
    if mode != "offline":
        spark.createDataFrame(
            [
                (
                    k,
                    v["mysql"]["lignes"],
                    v["mysql"]["cles"],
                    v["ecriture_s"] * 1.0,
                    v["lecture_s"],
                    "OK",
                )
                for k, v in tables.items()
            ],
            ["table", "lignes", "cles", "ecriture_s", "lecture_s", "egalite"],
        ).show()
        path = spark_sql.RESULTS / "mysql_integration_report.json"
        path.write_text(
            json.dumps(result, ensure_ascii=False, indent=2, default=str) + "\n",
            encoding="utf-8",
        )
        print(path)
    print(result["avertissement"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group()
    for mode, help_text in (
        ("offline", "Tester les sources sans MySQL"),
        ("resume", "Reprendre sans remplacement"),
        ("verify", "Relire uniquement les six tables"),
    ):
        group.add_argument(
            "--" + mode, dest="mode", action="store_const", const=mode, help=help_text
        )
    mode = parser.parse_args().mode or "init"
    password = None
    if mode != "offline":
        require(test_jdbc.JAR.is_file(), "Pilote absent, voir libs/README.md")
        with warnings.catch_warnings():
            warnings.simplefilter("error", GetPassWarning)
            password = getpass(f"Mot de passe MySQL de {test_jdbc.USER} : ")
    os.environ["PYSPARK_PYTHON"] = os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    builder = (
        SparkSession.builder.appName("RetailIntelligenceMySQL")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "50")
        .config("spark.sql.session.timeZone", "UTC")
    )
    if password is not None:
        builder = builder.config("spark.jars", test_jdbc.JAR.as_uri())
    spark = builder.getOrCreate()
    try:
        run(spark, mode, password)
    finally:
        spark.stop()


if __name__ == "__main__":
    try:
        main()
    except ValueError as exc:
        sys.exit(str(exc))
    except (KeyboardInterrupt, EOFError, GetPassWarning):
        sys.exit("Saisie interrompue ou indisponible.")
