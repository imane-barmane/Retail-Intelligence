"""Tests des exports physiques historiques après génération."""

from decimal import Decimal

import pyarrow.parquet as pq
import pytest

from data_engineering import export_kpis as kpi


@pytest.mark.parametrize("name", kpi.KEYS)
def test_export(name):
    path = kpi.DEST / name
    rows = pq.read_table(path).to_pylist()
    kpi.check_rows(name, rows)
    kpi.check_local(path, rows)
    summary = kpi.spark_sql.reference("spark_sql")
    if name in ("top_customers", "top_products_by_country"):
        source = summary[
            "clients_actifs" if name == "top_customers" else "top_5_par_pays"
        ]
        key = kpi.KEYS[name]
        assert {
            tuple(r[k] for k in key): {k: str(v) for k, v in r.items()} for r in rows
        } == {
            tuple(r[k] for k in key): {k: str(v) for k, v in r.items()} for r in source
        }
    elif name == "sales_summary":
        assert len(rows) == 1
        for key, value in summary["indicateurs"][0].items():
            assert str(rows[0][key]) == str(value)
    else:
        field = "montant" if name == "product_sales" else "ventes"
        assert sum(r[field] for r in rows) == Decimal(
            summary["indicateurs"][0]["ventes"]
        )
        if name == "monthly_sales":
            assert [r["mois"] for r in rows if r["incomplet"]] == ["2011-12"]


def test_duplicate():
    with pytest.raises(ValueError):
        kpi.check_rows("sales_summary", [{"id": 1}, {"id": 1}])
