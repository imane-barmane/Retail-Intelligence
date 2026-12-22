"""Audit Spark SQL en lecture seule des quantités atypiques."""

from pathlib import Path

from pyspark.sql import SparkSession

DATA = Path(__file__).resolve().parents[1] / "data" / "processed"


def audit(spark):
    for name in ("other_transactions", "returns", "transactions_clean", "sales"):
        spark.read.parquet((DATA / name).as_uri()).createOrReplaceTempView(name)

    def show(title, sql, n=20):
        print("\n" + title, flush=True)
        spark.sql(sql).show(n, truncate=False)

    # Le signe utilisé pour les montants est celui de la quantité, pas du prix.
    show(
        "Quantités et montants en GBP par signe de quantité",
        """
        SELECT COALESCE(transaction_type,'TOTAL') categorie, COUNT(*) lignes,
               COUNT_IF(quantity>0) n_pos, COUNT_IF(quantity<0) n_neg,
               COUNT_IF(quantity=0) n_zero,
               SUM(IF(quantity>0,quantity,0)) q_pos, SUM(IF(quantity<0,quantity,0)) q_neg,
               SUM(quantity) q_nette, MIN(quantity) q_min, MAX(quantity) q_max,
               SUM(IF(quantity>0,amount,0)) gbp_q_pos, SUM(IF(quantity<0,amount,0)) gbp_q_neg,
               SUM(amount) gbp_net
        FROM other_transactions GROUP BY ROLLUP(transaction_type) ORDER BY transaction_type NULLS LAST
    """,
    )
    details = """invoice, transaction_date, stock_code, description, description_status,
                 quantity, unit_price, amount, customer_id"""
    for category in ("adjustment", "zero_price", "invalid"):
        show(
            f"{category} : jusqu'à 20 quantités les plus négatives",
            f"""
            SELECT {details} FROM other_transactions
            WHERE transaction_type='{category}' AND quantity<0
            ORDER BY quantity, invoice, stock_code, invoice_date, description, unit_price, customer_id LIMIT 20
        """,
        )
    show(
        "Origine des descriptions et indicateurs des lignes négatives",
        """
        SELECT transaction_type, description_status, is_test, is_cancellation,
               COUNT(*) lignes, COUNT(customer_id) identifiees, SUM(quantity) quantite, SUM(amount) gbp
        FROM other_transactions WHERE quantity<0 GROUP BY 1,2,3,4 ORDER BY 1,2,3,4
    """,
    )
    show(
        "Libellés originaux à prix nul par quantité négative cumulée",
        """
        SELECT LOWER(TRIM(description)) libelle, COUNT(*) lignes, SUM(quantity) quantite
        FROM other_transactions WHERE transaction_type='zero_price' AND quantity<0
        AND description_status='original' GROUP BY 1 ORDER BY 3,1 LIMIT 20
    """,
    )
    show(
        "Contrôle des lignes invalides et des prix négatifs",
        f"""
        SELECT {details}, is_test, is_cancellation FROM other_transactions
        WHERE transaction_type='invalid' OR unit_price<0 ORDER BY invoice, stock_code
    """,
        40,
    )
    show(
        "Annulations par signe",
        """
        SELECT SIGN(quantity) signe, COUNT(*) lignes, SUM(quantity) quantite, SUM(amount) gbp
        FROM returns WHERE transaction_type='cancellation' GROUP BY 1 ORDER BY 1
    """,
    )
    show(
        "Facture complète de chaque annulation positive",
        f"""
        SELECT {details}, transaction_type, is_cancellation, is_adjustment FROM transactions_clean
        WHERE invoice IN (SELECT invoice FROM returns WHERE transaction_type='cancellation' AND quantity>0)
        ORDER BY invoice, stock_code
    """,
        100,
    )
    # Un montant identique ne suffit pas à prouver un lien entre deux factures.
    show(
        "Recherche de contre-écritures de même montant absolu",
        f"""
        SELECT {details}, transaction_type FROM transactions_clean
        WHERE ABS(amount) IN (SELECT ABS(amount) FROM returns
            WHERE transaction_type='cancellation' AND quantity>0)
        ORDER BY invoice_date, invoice
    """,
        50,
    )
    show(
        "KPI commerciaux et rapprochement du périmètre nettoyé",
        """
        WITH v AS (SELECT SUM(amount) ventes, SUM(quantity) unites, COUNT(DISTINCT invoice) commandes,
            COUNT(DISTINCT customer_id) acheteurs, SUM(IF(customer_id IS NULL,amount,0)) anonymes FROM sales),
        r AS (SELECT SUM(amount) avoirs, SUM(quantity) q_ret FROM returns),
        o AS (SELECT SUM(amount) autres, SUM(quantity) q_autres FROM other_transactions),
        c AS (SELECT SUM(amount) total, SUM(quantity) q_total FROM transactions_clean)
        SELECT ventes, unites, commandes, acheteurs, anonymes, ROUND(ventes/commandes,3) panier,
            avoirs, ventes+avoirs net_commercial, autres, total,
            total-ventes-avoirs-autres ecart_gbp, q_total-unites-q_ret-q_autres ecart_quantite
        FROM v CROSS JOIN r CROSS JOIN o CROSS JOIN c
    """,
    )


if __name__ == "__main__":
    session = (
        SparkSession.builder.appName("RetailIntelligenceAudit")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "50")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    try:
        audit(session)
    finally:
        session.stop()
