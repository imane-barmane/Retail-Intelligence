# Data Engineering et Spark SQL

[Installation Windows et macOS](../README.md#installation-sous-windows) · [Contrat des Parquet](../data/processed/README.md) · [Dashboard](../data/analytics/README.md) · [MySQL](mysql_integration.md)

## Architecture et dépendances

```text
Online Retail II (deux feuilles) → CSV UTF-8
  ├─ RDD → statistiques de référence → exploration DataFrames
  └─ normalisation et déduplication → classification → analyse DataFrames
       └─ sept Parquet Snappy → vues Spark SQL + audit
            ├─ six exports historiques → Pandas / PyArrow → Dashboard
            ├─ six tables JDBC → relecture MySQL et rapprochement
            ├─ rfm_input → segmentation ML
            └─ transactions_clean → source de simulation du flux
```

Les traitements Spark SQL utilisent local[2], 50 partitions de mélange et UTC.
Le dossier results contient les rapports de référence. L'export analytique et
MySQL partagent les calculs Spark. Chacun fonctionne indépendamment de l'autre.

## Vérifier une installation existante

Depuis la racine avec le venv activé, les commandes suivantes n'écrivent
ni Parquet ni tables. Les tests des exports nécessitent les six jeux publiés.
Ruff est un outil de développement à installer séparément.

```sh
python -m pip check
python -m compileall -q data_engineering tests test_spark.py
python -m ruff check data_engineering tests test_spark.py
python -m pytest -q tests
python data_engineering/audit_quantities.py
python data_engineering/mysql_integration.py --offline
```

Le mode hors ligne valide la préparation des six tables. Pour vérifier la base
actuelle, utiliser la commande avec --verify ci-dessous. Le rapport JSON d'une
exécution passée décrit uniquement l'état observé pendant cette exécution.

## Reconstruction complète sur demande

Exécuter une étape à la fois et arrêter au premier échec. Éviter cette séquence
sur une copie partagée qui contient déjà des sorties validées. La conversion
remplace le CSV et save_parquet remplace les sept répertoires après validation.
Les scripts d'analyse réécrivent leurs rapports. L'export KPI vérifie les sorties
existantes et refuse les différences. Archiver celles-ci avant une reconstruction
intentionnelle sur de nouvelles données.

```sh
python data_engineering/download_dataset.py
python data_engineering/convert_dataset.py
python data_engineering/rdd_basics.py
python data_engineering/rdd_analysis.py
python data_engineering/exploration.py
python data_engineering/preprocessing.py
python data_engineering/dataframe_analysis.py
python data_engineering/save_parquet.py
python data_engineering/spark_sql.py
python data_engineering/audit_quantities.py
python data_engineering/export_kpis.py
python -m pytest -q tests
```

Le téléchargement valide l'archive du classeur local avant tout nouvel accès UCI.
La conversion vérifie les deux en-têtes et le nombre de lignes. L'exploration
compare dix mesures au rapport RDD. La préparation vérifie la conservation par
catégorie. Les contrôles avant et après export couvrent notamment les schémas,
empreintes, clés, sommes et codecs. Spark SQL dépend des rapports RDD, de
prétraitement et DataFrames. L'export KPI vérifie aussi le rapport Spark SQL.

## MySQL et JDBC

MySQL Server 8.0.44, base retail_intelligence, compte retail_user, URL
`jdbc:mysql://localhost:3306/retail_intelligence`. Installer le
[Connector/J 9.7.0](../libs/README.md) dans `libs/mysql-connector-j-9.7.0.jar`.
Le pilote `com.mysql.cj.jdbc.Driver` est chargé via spark.jars avant la
création de session. Saisir le mot de passe uniquement à l'invite masquée.

Pour une base déjà alimentée, SELECT suffit pour la relecture avec accès
aux métadonnées. Le test affiche la constante 1, la version et la base active.
La vérification compare les schémas, clés, effectifs, sommes et lignes à Spark.
Elle actualise le rapport local en cas de succès.

```sh
python data_engineering/test_jdbc.py
python data_engineering/mysql_integration.py --verify
```

Pour une base préparée mais sans les six tables, lancer une seule fois
`python data_engineering/mysql_integration.py` avec CREATE, INSERT et SELECT.
En cas d'interruption, consulter [les conditions de reprise](mysql_integration.md)
avant d'utiliser --resume. Chaque table est chargée séparément. Une reprise
refuse une table partiellement remplie. Aucun remplacement automatique.

| Table | Lignes relues dans le rapport | Clé |
|---|---:|---|
| customers | 5 942 | customer_id |
| products | 5 131 | stock_code |
| sales_summary | 1 | id |
| monthly_sales | 25 | mois |
| country_sales | 43 | country |
| product_sales | 4 724 | stock_code |

Les 15 866 lignes additionnent des grains différents. Les 5 942 clients
référencés incluent des personnes sans achat positif. Les 5 131 références
produits incluent des codes absents des ventes positives.

## Rapprochement des volumes et des montants

| Périmètre | Lignes | Quantité signée | Montant signé en GBP |
|---|---:|---:|---:|
| CSV source | 1 067 371 | 10 608 492 | 19 287 250,568 |
| Occurrences excédentaires retirées | 34 335 | 198 713 | 431 716,870 |
| transactions_clean | 1 033 036 | 10 409 779 | 18 855 533,698 |
| sales | 1 003 356 | 11 188 060 | 19 643 778,307 |
| returns | 19 100 | −476 814 | −1 462 028,110 |
| other_transactions | 10 580 | −301 467 | 673 783,501 |

Les trois dernières lignes reconstituent transactions_clean. Les quantités
signées mélangent marchandises et écritures opérationnelles. Pour les unités
vendues, utiliser sales. Les doublons exacts sont définis sur les huit colonnes
source. Sans identifiant de ligne, des achats réellement répétés peuvent être
indiscernables. Les codes normalisés peuvent réunir plusieurs variantes source.

## Définitions commerciales

- Ventes positives = somme de quantity × unit_price sur sales. Les 226 760
  lignes anonymes représentent 2 575 195,570 GBP. Les 776 596 lignes identifiées
  représentent 17 068 582,737 GBP.
- Net commercial = ventes positives + montant signé de returns, soit
  18 181 750,197 GBP. Ajustements, prix nuls et invalides restent hors calcul.
  Ce périmètre ne mesure ni marge ni résultat comptable.
- 39 516 commandes = factures distinctes de sales. 5 852 acheteurs = identifiants
  clients distincts non nuls de sales. Panier = ventes positives divisées par les
  commandes, soit 497,109 GBP après arrondi au millième.
- Montants en décimal, chaînes dans les rapports JSON. Décembre 2011 s'arrête
  le 9. La variation mensuelle de −57,68 % compare une période partielle à
  novembre complet et ne suffit pas à établir une baisse de la demande.

## Audit des quantités négatives

| Catégorie | Lignes | Quantités positives | Quantités négatives | Solde | GBP |
|---|---:|---:|---:|---:|---:|
| adjustment | 4 617 | 24 560 | −56 | 24 504 | 673 580,001 |
| zero_price | 5 947 | 243 231 | −569 258 | −326 027 | 0,000 |
| invalid | 16 | 61 | −5 | 56 | 203,500 |

Les 3 390 lignes négatives à prix nul n'ont pas de client identifié. Sur ces
lignes, 757 descriptions sont originales, 2 254 imputées et 379 inconnues.
Certains libellés originaux mentionnent dons, destruction, articles endommagés
ou erreurs de saisie. Une description imputée ne prouve pas le motif initial.
Un prix nul ne permet pas de chiffrer une perte économique. Les quatre lignes
invalides négatives sont des annulations de tests, pour −22,500 GBP.

Les 19 100 lignes de returns sont classées cancellation. C496350 est l'unique
quantité positive (+1, Manual, +373,570 GBP). Le préfixe C prime sur le signal
d'ajustement. C500697 et 501668 ont le même montant absolu. Une régularisation
est plausible, sans lien documentaire établi. La ligne reste incluse avec son
signe. Aucune correction supplémentaire n'est appliquée.

## Interfaces aval

- Dashboard — lire les six [exports historiques](../data/analytics/README.md).
  Les deux classements sont tronqués. Pour des filtres combinés, repartir de
  sales et, pour le net, returns. Recalculer comptes distincts et paniers.
- Machine Learning — utiliser rfm_input pour les achats identifiés, customers
  pour le référentiel et returns pour étudier la politique de retours.
  La date de référence RFM et la prise en compte des annulations restent à définir.
- Streaming — utiliser le schéma de transactions_clean comme référence pour
  une simulation. Séparer les événements, sorties et checkpoints du flux des
  agrégats historiques. Ne pas ajouter une relecture de l'historique aux KPI.
