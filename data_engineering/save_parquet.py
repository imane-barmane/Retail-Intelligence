"""Écrit, relit et publie les datasets Parquet validés de Retail Intelligence."""

import json
import os
import shutil
import sys
from decimal import Decimal
from statistics import median
from time import perf_counter
from uuid import uuid4

from dataframe_analysis import build_references, prepared_views
from exploration import (
    COLUMNS,
    RESULTS,
    ROOT,
    SOURCE,
    count_if,
    records,
    typed_projection,
)
from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

PROCESSED = ROOT / "data" / "processed"
REPORT = RESULTS / "parquet_report.json"
VIEWS = {
    "transactions_clean": "df_clean", "sales": "df_sales", "returns": "df_returns",
    "other_transactions": "df_other", "rfm_input": "df_rfm",
}
KEYS = {"customers": "customer_id", "products": "stock_code"}
LAYOUT = {
    "transactions_clean": (4, "Historique dédupliqué, toutes catégories."),
    "sales": (4, "Ventes positives de marchandises, y compris sans client identifié."),
    "returns": (1, "Retours et annulations, montants signés."),
    "other_transactions": (1, "Ajustements, lignes à prix nul et lignes invalides."),
    "rfm_input": (3, "Ventes positives avec client identifié pour le futur module RFM."),
    "customers": (1, "Référentiel des identifiants clients."),
    "products": (1, "Référentiel des produits et des descriptions observées."),
}


def profile(frame, key=None):
    """Contrôle également les valeurs par une empreinte indépendante de l'ordre."""
    names = frame.columns
    row_json = F.to_json(F.struct(*names), {"ignoreNullFields": "false"})
    expressions = [
        F.count("*").alias("lignes"),
        F.sum(F.xxhash64(row_json).cast("decimal(38,0)")).alias("empreinte_multiensemble"),
        F.struct(*(count_if(F.col(name).isNull()).alias(name) for name in names)).alias("nulles"),
    ]
    for name in ("quantity", "amount"):
        if name in names:
            expressions.append(F.sum(name).alias(name))
    for field in frame.schema:
        if isinstance(field.dataType, (DateType, TimestampType)):
            expressions.append(F.struct(
                F.min(field.name).cast("string").alias("min"),
                F.max(field.name).cast("string").alias("max"),
            ).alias(field.name + "_bornes"))
    if key:
        expressions.append(F.countDistinct(key).alias("cles_distinctes"))
    if "is_customer_identified" in names:
        expressions.append(count_if(~F.col("is_customer_identified")).alias("clients_non_identifies"))
    return {"profil": frame.agg(*expressions).first().asDict(recursive=True), "schema": frame.schema.jsonValue()}


def require(checks):
    failures = [name for name, ok in checks.items() if not ok]
    if failures:
        raise ValueError(f"Contrôles essentiels en échec : {', '.join(failures)}")


def reconcile(profiles, baseline, advanced):
    statistics = {name: entry["profil"] for name, entry in profiles.items()}
    checks = {}
    for name, view in VIEWS.items():
        a, b = statistics[name], baseline["dataframes"][view]
        checks[name + "_reference"] = (
            a["lignes"] == b["lignes"] and a["quantity"] == b["quantite_signee"]
            and a["amount"] == Decimal(b["montant_signe"])
        )
    checks["colonnes_clean_reference"] = (
        len(profiles["transactions_clean"]["schema"]["fields"]) == baseline["dimensions"]["df_clean"][1]
    )
    for name, key, reference in (
        ("customers", "customer_id", "referentiel_clients"), ("products", "stock_code", "referentiel_produits"),
    ):
        data = statistics[name]
        checks[name + "_cles_uniques_et_effectif"] = (
            data["lignes"] == data["cles_distinctes"] == advanced["referentiels_jointures"][reference]["lignes"]
            and data["nulles"][key] == 0
        )
    for name, expected in (("sales", 226_760), ("rfm_input", 0)):
        data = statistics[name]
        checks[name + "_clients_non_identifies"] = (
            data["nulles"]["customer_id"] == data["clients_non_identifies"] == expected
        )
    checks["reconciliation_vues"] = all(
        sum(statistics[name][metric] for name in ("sales", "returns", "other_transactions"))
        == statistics["transactions_clean"][metric] for metric in ("lignes", "quantity", "amount")
    )
    return checks


def file_info(spark, directory):
    """Lit le codec effectif dans les pieds de fichiers Parquet."""
    files = sorted(directory.rglob("*.parquet"))
    jvm = spark.sparkContext._jvm
    configuration = spark.sparkContext._jsc.hadoopConfiguration()
    codecs = set()
    for path in files:
        source = jvm.org.apache.parquet.hadoop.util.HadoopInputFile.fromPath(
            jvm.org.apache.hadoop.fs.Path(path.as_uri()), configuration
        )
        reader = jvm.org.apache.parquet.hadoop.ParquetFileReader.open(source)
        try:
            for block in reader.getFooter().getBlocks():
                for column in block.getColumns():
                    codecs.add(column.getCodec().name())
        finally:
            reader.close()
    return {
        "octets": sum(item.stat().st_size for item in files), "nombre_fichiers": len(files),
        "codecs": sorted(codecs),
        "fichiers": [{"nom": item.name, "octets": item.stat().st_size} for item in files],
    }


def schemas_match(before, after):
    # La nullabilité du schéma relu peut différer; les types et précisions doivent être identiques.
    return [(field["name"], field["type"]) for field in before["fields"]] == [
        (field["name"], field["type"]) for field in after["fields"]
    ]


def benchmark(spark, stage, eda, timed):
    """Compare les mêmes huit champs typés, sur les mêmes lignes et calculs."""
    raw_schema = StructType([StructField(name, StringType()) for name in COLUMNS])
    schema = StructType.fromJson(eda["schema"])

    def csv_source():
        raw = spark.read.schema(raw_schema).options(
            header=True, multiLine=True, quote='"', escape='"', enforceSchema=False,
            mode="FAILFAST", nullValue="\x00", emptyValue="",
        ).csv(SOURCE.as_uri())
        return typed_projection(raw, schema).select(*COLUMNS)

    comparison_path = stage / "benchmark_original_8_champs"
    timed("benchmark_ecriture_temporaire", lambda: csv_source().write.option(
        "compression", "snappy"
    ).parquet(comparison_path.as_uri()))
    sources = {"csv": csv_source, "parquet": lambda: spark.read.parquet(comparison_path.as_uri())}

    def selection(frame):
        return frame.select("Invoice", "StockCode", "Quantity").agg(
            F.count("*").alias("lignes"),
            F.sum(F.xxhash64("Invoice", "StockCode", "Quantity").cast("decimal(38,0)")).alias("empreinte"),
        ).first().asDict()

    def commercial(frame):
        return records(frame.groupBy("Country").agg(
            F.count("*").alias("lignes"),
            F.sum(F.col("Quantity") * F.col("Price")).alias("montant_signe"),
        ).orderBy("Country"))

    measures = {}
    for name, operation in (("selection_trois_colonnes", selection), ("agregation_par_pays", commercial)):
        initial, repeats = {}, {key: [] for key in sources}
        expected = None
        orders = (("csv", "parquet"), ("parquet", "csv"), ("csv", "parquet"), ("parquet", "csv"))
        for index, order in enumerate(orders):
            for kind in order:
                start = perf_counter()
                result = operation(sources[kind]())
                seconds = round(perf_counter() - start, 3)
                if expected is None:
                    expected = result
                require({f"benchmark_{name}_meme_resultat": result == expected})
                if index == 0:
                    initial[kind] = seconds
                else:
                    repeats[kind].append(seconds)
        measures[name] = {
            "premier_passage_secondes": initial, "repetitions_secondes": repeats,
            "mediane_repetitions_secondes": {key: median(values) for key, values in repeats.items()},
            "resultats_identiques": True,
        }
        print(f"Benchmark {name} : {measures[name]}", flush=True)
    csv_profile, parquet_profile = profile(csv_source()), profile(sources["parquet"]())
    require({
        "benchmark_huit_champs": csv_profile["profil"] == parquet_profile["profil"],
        "benchmark_effectif": csv_profile["profil"]["lignes"] == eda["dimensions"]["lignes"],
        "benchmark_schema": schemas_match(csv_profile["schema"], parquet_profile["schema"]),
    })
    return {
        "csv_original_octets": SOURCE.stat().st_size, "parquet_temporaire": file_info(spark, comparison_path),
        "lignes_et_schema_identiques": True, "mesures": measures,
        "conditions": "Premier passage chronométré sans cache Spark, puis trois répétitions sans persist. "
        "Les caches du système ne sont pas purgés; un état froid disque n'est pas garanti, "
        "notamment après l'écriture du Parquet temporaire. L'ordre alterne entre les formats.",
        "note_taille": "Le Parquet temporaire a le même périmètre que le CSV. "
        "Les exports nettoyés ont un périmètre différent et se recouvrent.",
    }


def readme(report):
    datasets = report["datasets"]
    lines = [
        "# Datasets Parquet Retail Intelligence", "",
        (
            "Exports Snappy validés par relecture. Montants en GBP et session Spark en UTC "
            "pour les dates issues du CSV sans offset."
        ), "",
        "| Dataset | Lignes | Colonnes | Fichiers | Usage |",
        "|---|---:|---:|---:|---|",
    ]
    for name, (_, description) in LAYOUT.items():
        item = datasets[name]
        lines.append(f"| {name} | {item['apres']['profil']['lignes']} | "
                     f"{len(item['apres']['schema']['fields'])} | {item['nombre_fichiers']} | {description} |")
    lines.extend(["", "## Schémas", "",
                  (
                      "Schéma commun aux cinq datasets transactionnels. La lecture Parquet peut modifier "
                      "la nullabilité des champs. Les noms, types et précisions sont conservés."
                  ), "",
                  "| Colonne | Type Spark |", "|---|---|"])
    for field in datasets["transactions_clean"]["apres"]["schema"]["fields"]:
        lines.append(f"| {field['name']} | {field['type']} |")
    lines.extend(["", "| Référentiel | Colonnes et types |", "|---|---|"])
    for name in KEYS:
        fields = datasets[name]["apres"]["schema"]["fields"]
        lines.append(f"| {name} | " + ", ".join(f"{field['name']} ({field['type']})" for field in fields) + " |")
    lines.extend([
        "", "## Préparation et limites", "",
        (
            "- Une occurrence est conservée par combinaison exacte des huit champs bruts. "
            "Sans identifiant de ligne, des achats répétés peuvent être identiques."
        ),
        (
            "- Les colonnes *_source conservent les identifiants d'origine. Les factures et codes produits "
            "normalisés sont en majuscules. Les clients manquants restent à null."
        ),
        (
            "- description_status distingue original, imputed et unknown. L'imputation demande une "
            "majorité stricte et au moins deux observations. Les cas inconnus prennent UNKNOWN. "
            "catalog_description vient d'une description originale et peut rester nulle."
        ),
        (
            "- amount conserve le signe de quantity × unit_price. day_of_week suit ISO (lundi = 1). "
            "Les indicateurs is_* décrivent des propriétés indépendantes."
        ),
        (
            "- transaction_type est exclusif : sale, cancellation, return, adjustment, zero_price ou invalid. "
            "Les tests et défauts obligatoires sont prioritaires, puis les annulations, ajustements, prix "
            "invalides ou nuls, puis le signe de la quantité. Cet export comporte zéro ligne de type return."
        ),
        (
            "- Les ventes positives sont mesurées séparément du chiffre d'affaires net. Décembre 2011 "
            "est incomplet. rfm_input contient des ventes positives avec client identifié. Le calcul RFM "
            "reste à faire et le traitement des retours dans ce calcul reste à définir."
        ),
        "", "## Lecture et choix du dataset", "",
        "```python", "from pathlib import Path", "",
        'processed = Path("data/processed").resolve()',
        'sales = spark.read.parquet((processed / "sales").as_uri())',
        'products = spark.read.parquet((processed / "products").as_uri())',
        'rfm_input = spark.read.parquet((processed / "rfm_input").as_uri())',
        'sales_with_catalog = sales.join(products, "stock_code", "left")',
        "```", "",
        "- Analyse commerciale et tableaux de bord : sales.",
        "- Audit et réconciliation : transactions_clean. Analyses ciblées hors ventes : returns ou other_transactions.",
        (
            "- Enrichissement : customers par customer_id, products par stock_code. "
            "Une jointure gauche conserve les ventes anonymes."
        ),
        "- Segmentation future : rfm_input, sous-ensemble de sales.",
        "", (
            "Éviter le double comptage. sales, returns et other_transactions forment une partition de "
            "transactions_clean. Ajouter rfm_input à sales ou les vues à transactions_clean compterait certaines lignes deux fois."
        ), "",
    ])
    return "\n".join(lines)


def publish(stage, export):
    previous = stage / "processed_precedent"
    if PROCESSED.exists():
        allowed = set(LAYOUT) | {"README.md"}
        if PROCESSED.is_symlink() or not PROCESSED.is_dir() or any(
            child.name not in allowed for child in PROCESSED.iterdir()
        ):
            raise ValueError(f"Le dossier {PROCESSED} contient des éléments hors export.")
        PROCESSED.rename(previous)
    try:
        export.rename(PROCESSED)
        try:
            (stage / REPORT.name).replace(REPORT)
        except OSError:
            PROCESSED.rename(export)
            raise
    except OSError:
        if previous.exists():
            previous.rename(PROCESSED)
        raise


def save_and_validate(spark, stage, eda, baseline, advanced):
    times = {}

    def timed(label, operation):
        start = perf_counter()
        result = operation()
        times[label] = round(perf_counter() - start, 3)
        print(f"{label} : {times[label]:.3f} s", flush=True)
        return result

    views = timed("preparation_reutilisee", lambda: prepared_views(spark, eda))
    clean = views["df_clean"]
    references = []
    try:
        references = [frame.persist(StorageLevel.MEMORY_AND_DISK) for frame in build_references(clean)]
        frames = {name: views[view] for name, view in VIEWS.items()}
        frames.update(dict(zip(KEYS, references)))
        before = {name: timed("controle_avant_" + name, lambda frame=frame, name=name: profile(frame, KEYS.get(name)))
                  for name, frame in frames.items()}
        before_checks = reconcile(before, baseline, advanced)
        require(before_checks)
        export = stage / "processed"
        export.mkdir()
        after, datasets = {}, {}
        for name, frame in frames.items():
            count, _ = LAYOUT[name]
            output = export / name
            if count == 1:
                partitioned, strategy = frame.coalesce(1), "Un fichier pour ce petit dataset."
            else:
                partitioned, strategy = frame.repartition(count), "Répartition des lignes sur plusieurs fichiers."
            timed("ecriture_" + name, lambda partitioned=partitioned, output=output: partitioned.write.option(
                "compression", "snappy"
            ).parquet(output.as_uri()))
            after[name] = timed("relecture_" + name, lambda output=output, name=name: profile(
                spark.read.parquet(output.as_uri()), KEYS.get(name)
            ))
            files = file_info(spark, output)
            checks = {
                "schema_noms_types_precision": schemas_match(before[name]["schema"], after[name]["schema"]),
                "concordance_profil_et_empreinte": before[name]["profil"] == after[name]["profil"],
                "codec_snappy": files["codecs"] == ["SNAPPY"],
                "nombre_fichiers_attendu": files["nombre_fichiers"] == count,
            }
            require({name + "_" + key: valid for key, valid in checks.items()})
            datasets[name] = {
                "chemin": (PROCESSED / name).relative_to(ROOT).as_posix(),
                "avant": before[name], "apres": after[name], **files,
                "partitionnement": {"partitions_ecriture": count, "colonnes": [], "strategie": strategy},
                "controles": checks,
            }
        after_checks = reconcile(after, baseline, advanced)
        require(after_checks)
        months = clean.select("year", "month").distinct().count()
        datasets["transactions_clean"]["partitionnement"].update({
            "option_etudiee": "partitionBy(year, month)", "mois_distincts": months,
            "fichiers_minimum_estimes_avec_option": months,
            "octets_moyens_estimes_par_mois": round(datasets["transactions_clean"]["octets"] / months),
            "decision": "Quatre fichiers sans partitionnement par colonne. Le découpage mensuel "
            "imposerait au moins un fichier par mois, avec un faible volume moyen.",
        })
    finally:
        for frame in [*references, clean]:
            frame.unpersist(blocking=True)
    measured = timed("benchmark_total", lambda: benchmark(spark, stage, eda, timed))
    return {
        "spark": {"version": spark.version, "master": spark.sparkContext.master,
                  "sql_shuffle_partitions": int(spark.conf.get("spark.sql.shuffle.partitions"))},
        "datasets": datasets, "benchmark": measured,
        "controles_qualite": {"avant_ecriture": before_checks, "apres_relecture": after_checks},
        "temps_secondes": times,
        "avertissements": [
            "Premier passage sans cache Spark; un cache disque froid ne peut pas être garanti.",
            "Les empreintes ignorent l'ordre des lignes. La nullabilité du schéma Parquet peut différer.",
        ],
    }


def main():
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    eda = json.loads((RESULTS / "eda_report.json").read_text(encoding="utf-8"))
    baseline = json.loads((RESULTS / "preprocessing_report.json").read_text(encoding="utf-8"))
    advanced = json.loads((RESULTS / "dataframe_analysis_report.json").read_text(encoding="utf-8"))
    data_dir = PROCESSED.parent.resolve()
    stage = data_dir / f".parquet-staging-{uuid4().hex}"
    stage.mkdir()
    spark = None
    published = False
    try:
        spark = (SparkSession.builder.appName("RetailIntelligenceSaveParquet").master("local[2]")
                 .config("spark.sql.shuffle.partitions", "50")
                 .config("spark.sql.session.timeZone", "UTC").getOrCreate())
        start = perf_counter()
        report = save_and_validate(spark, stage, eda, baseline, advanced)
        report["temps_secondes"]["validation_et_benchmark_total"] = round(perf_counter() - start, 3)
        export = stage / "processed"
        (export / "README.md").write_text(readme(report), encoding="utf-8")
        (stage / REPORT.name).write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n",
                                        encoding="utf-8")
        publish(stage, export)
        published = True
        print(f"Exports validés et publiés : {PROCESSED}", flush=True)
        print(f"Rapport enregistré : {REPORT}", flush=True)
    finally:
        try:
            if spark is not None:
                spark.stop()
        finally:
            if (stage / "processed_precedent").exists() and not published:
                print(f"Sauvegarde précédente conservée à {stage}", file=sys.stderr)
            elif stage.resolve() == stage and stage.parent == data_dir:
                shutil.rmtree(stage)


if __name__ == "__main__":
    main()
