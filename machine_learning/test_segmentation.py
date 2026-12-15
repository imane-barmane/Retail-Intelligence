from pathlib import Path
from pyspark.sql import SparkSession

SORTIE = Path(__file__).resolve().parent / "resultats"

def test_segments():
    spark = SparkSession.builder.master("local[1]").appName("test").getOrCreate()
    d = spark.read.parquet(str(SORTIE / "segments_clients"))
    assert d.count() == 5852
    assert d.select("customer_id").distinct().count() == 5852
    noms = {r[0] for r in d.select("nom_segment").distinct().collect()}
    assert noms == {"Nouveaux", "Perdus", "Champions", "A risque"}
    assert d.filter("recency <= 0 OR frequency <= 0 OR monetary <= 0").count() == 0