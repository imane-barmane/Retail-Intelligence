# Données historiques du Dashboard

Ces six répertoires sont des jeux Parquet Snappy indépendants issus de
`data/processed/`. Historique du 1er décembre 2009 au 9 décembre 2011 inclus.
**Décembre 2011 est incomplet.** Sa variation mensuelle compare neuf jours à
un mois entier. Ne pas l'interpréter comme une baisse à période comparable.

Aucune donnée streaming n'entre dans ces chiffres. Dans Streamlit, utiliser
des sources, des caches et des vues séparés pour le temps réel. Ne jamais
concaténer le flux et cet historique sans rapprochement et dédoublonnage.

## Lecture depuis la racine du projet

```python
import pandas as pd
import pyarrow.parquet as pq

mensuel = pd.read_parquet("data/analytics/monthly_sales", engine="pyarrow",
                          dtype_backend="pyarrow").sort_values("mois")
kpi = pq.read_table("data/analytics/sales_summary").to_pylist()[0]
```

Lire un seul sous-dossier à la fois. L'ordre physique des lignes n'est pas
garanti. Les montants en livres sterling sont des DECIMAL(24,3), la variation
en pourcentage est DECIMAL(24,2). Garder les décimales pour calculer et
rapprocher les KPI. Pour Plotly, convertir au besoin une copie destinée au tracé.
Les identifiants sont des chaînes, y compris les codes avec zéros initiaux.
Les compteurs et quantités sont des entiers 64 bits. Les dates sont des DATE.

## Dictionnaire

Les ventes positives proviennent de sales, y compris les achats anonymes.
Une commande est une facture distincte. Les quantités correspondent aux
unités vendues et les lignes aux enregistrements de vente après prétraitement.

| Répertoire et grain | Colonnes et définitions |
|---|---|
| sales_summary, une ligne | id = 1. ventes en GBP, retours_signes = somme signée de returns (annulations incluses), net_commercial = ventes + retours_signes, hors other_transactions. commandes = factures distinctes, acheteurs = clients identifiés distincts, panier_moyen = ventes / commandes en GBP. anonymes = ventes sans client en GBP, lignes_anonymes = nombre de ces lignes. anomalies = lignes de sales avec montant nul, absent ou négatif, facture absente ou catégorie différente de sale. |
| monthly_sales, un mois | mois au format AAAA-MM, lignes, commandes, ventes en GBP. precedent = ventes du mois précédent, variation = ventes moins precedent en GBP, variation_pct = 100 × variation / precedent. Comparaisons absentes au premier mois, pourcentage absent si base nulle. dernier_jour = dernière date de vente observée, incomplet = 1 pour décembre 2011, 0 sinon. |
| country_sales, un pays | country = pays de la transaction, commandes, quantite en unités et ventes en GBP. |
| product_sales, un produit vendu | stock_code = code normalisé, quantite en unités, montant des ventes en GBP. Pour les libellés, jointure gauche avec data/processed/products sur stock_code, catalog_description peut manquer. |
| top_products_by_country, une position par pays | country, position_pays de 1 à 5, stock_code, quantite et montant en GBP. Classement par quantité décroissante, puis code croissant pour départager les égalités. |
| top_customers, un client classé | customer_id, commandes, ventes en GBP, panier en GBP par commande, produits = codes distincts, dernier_achat = date de dernière vente. Au moins deux commandes. Dix premiers par commandes décroissantes, puis ventes décroissantes, puis identifiant croissant. |

## Filtres et limites

- Les tables sont des projections du même historique. Ne pas additionner les
  totaux des différents répertoires. Les classements sont tronqués et ne
  couvrent pas toutes les ventes.
- Pour une période composée de mois complets, sommer les ventes mensuelles.
  Pour un pays et une période, un produit et un pays, une fraction de mois,
  ou un classement filtré, filtrer d'abord les lignes de `data/processed/sales`.
  Recalculer ensuite les sommes, les rangs et les variations sur ce périmètre.
- Recompter les factures distinctes (invoice) et les clients distincts non nuls
  (customer_id) après filtrage. Additionner des comptes distincts peut compter
  plusieurs fois une commande ou un client. Recalculer le panier par division
  des ventes par le nombre de commandes, sans moyenner les paniers.
- Pour le net filtré, appliquer les mêmes dimensions à `data/processed/returns`
  et ajouter les montants signés aux ventes. Garder les ventes anonymes pour
  les indicateurs globaux. Ne pas joindre ventes et retours ligne à ligne.

## Reproduction

Dans le terminal VS Code configuré pour le projet, avec les dépendances de
requirements.txt, exécuter `python data_engineering/export_kpis.py` depuis la
racine. Les Parquet historiques et les rapports RDD, prétraitement, DataFrames
et Spark SQL validés sont nécessaires. Aucun serveur MySQL, mot de passe ou
pilote JDBC requis. Le script vérifie les sorties existantes sans les écraser.
En cas de changement de référence, archiver séparément les anciens exports
avant une nouvelle génération. Voir `results/kpi_export_report.json` pour les
schémas, effectifs et rapprochements du dernier succès.
