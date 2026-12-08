# Datasets Parquet Retail Intelligence

Exports Snappy validés par relecture. Montants en GBP et session Spark en UTC pour les dates issues du CSV sans offset.

| Dataset | Lignes | Colonnes | Fichiers | Usage |
|---|---:|---:|---:|---|
| transactions_clean | 1033036 | 30 | 4 | Historique dédupliqué, toutes catégories. |
| sales | 1003356 | 30 | 4 | Ventes positives de marchandises, y compris sans client identifié. |
| returns | 19100 | 30 | 1 | Retours et annulations, montants signés. |
| other_transactions | 10580 | 30 | 1 | Ajustements, lignes à prix nul et lignes invalides. |
| rfm_input | 776596 | 30 | 3 | Ventes positives avec client identifié pour le futur module RFM. |
| customers | 5942 | 1 | 1 | Référentiel des identifiants clients. |
| products | 5131 | 2 | 1 | Référentiel des produits et des descriptions observées. |

## Schémas

Schéma commun aux cinq datasets transactionnels. La lecture Parquet peut modifier la nullabilité des champs. Les noms, types et précisions sont conservés.

| Colonne | Type Spark |
|---|---|
| stock_code | string |
| invoice | string |
| description | string |
| quantity | integer |
| invoice_date | timestamp |
| unit_price | decimal(11,3) |
| customer_id | string |
| country | string |
| invoice_source | string |
| stock_code_source | string |
| customer_id_source | string |
| description_status | string |
| is_cancellation | boolean |
| is_negative_quantity | boolean |
| is_zero_quantity | boolean |
| is_missing_quantity | boolean |
| is_negative_price | boolean |
| is_zero_price | boolean |
| is_missing_price | boolean |
| is_adjustment | boolean |
| is_unusual_stock_code | boolean |
| is_test | boolean |
| transaction_type | string |
| amount | decimal(22,3) |
| transaction_date | date |
| year | integer |
| month | integer |
| year_month | string |
| day_of_week | integer |
| is_customer_identified | boolean |

| Référentiel | Colonnes et types |
|---|---|
| customers | customer_id (string) |
| products | stock_code (string), catalog_description (string) |

## Préparation et limites

- Une occurrence est conservée par combinaison exacte des huit champs bruts. Sans identifiant de ligne, des achats répétés peuvent être identiques.
- Les colonnes *_source conservent les identifiants d'origine. Les factures et codes produits normalisés sont en majuscules. Les clients manquants restent à null.
- description_status distingue original, imputed et unknown. L'imputation demande une majorité stricte et au moins deux observations. Les cas inconnus prennent UNKNOWN. catalog_description vient d'une description originale et peut rester nulle.
- amount conserve le signe de quantity × unit_price. day_of_week suit ISO (lundi = 1). Les indicateurs is_* décrivent des propriétés indépendantes.
- transaction_type est exclusif : sale, cancellation, return, adjustment, zero_price ou invalid. Les tests et défauts obligatoires sont prioritaires, puis les annulations, ajustements, prix invalides ou nuls, puis le signe de la quantité. Cet export comporte zéro ligne de type return.
- Les ventes positives sont mesurées séparément du chiffre d'affaires net. Décembre 2011 est incomplet. rfm_input contient des ventes positives avec client identifié. Le calcul RFM reste à faire et le traitement des retours dans ce calcul reste à définir.

## Lecture et choix du dataset

```python
from pathlib import Path

processed = Path("data/processed").resolve()
sales = spark.read.parquet((processed / "sales").as_uri())
products = spark.read.parquet((processed / "products").as_uri())
rfm_input = spark.read.parquet((processed / "rfm_input").as_uri())
sales_with_catalog = sales.join(products, "stock_code", "left")
```

- Analyse commerciale et tableaux de bord : sales.
- Audit et réconciliation : transactions_clean. Analyses ciblées hors ventes : returns ou other_transactions.
- Enrichissement : customers par customer_id, products par stock_code. Une jointure gauche conserve les ventes anonymes.
- Segmentation future : rfm_input, sous-ensemble de sales.

Éviter le double comptage. sales, returns et other_transactions forment une partition de transactions_clean. Ajouter rfm_input à sales ou les vues à transactions_clean compterait certaines lignes deux fois.
