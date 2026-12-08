# Retail Intelligence

Projet académique d’analyse distribuée des transactions d’un commerce en ligne. Le pipeline transforme les deux feuilles d’Online Retail II en jeux Parquet validés. Ces jeux alimentent le streaming, la segmentation client et le tableau de bord.

**Données** — Chen, Daqing (2012), *Online Retail II*, UCI Machine Learning Repository, licence [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Les fichiers Parquet et les rapports sont des adaptations qui ajoutent des contrôles, une déduplication, des catégories et des variables dérivées. [Source et DOI](https://doi.org/10.24432/C5CG6D)

## Équipe et fichiers de départ

| Membre | Responsabilité | Entrées et références |
|---|---|---|
| Barmane Imane | Data Engineering et Spark SQL | [Scripts](data_engineering/), [rapport EDA](results/eda_report.json), [rapport Parquet](results/parquet_report.json) |
| Trombati Malak | Machine Learning | [rfm_input](data/processed/rfm_input/), [returns](data/processed/returns/), [règles de préparation](results/preprocessing_report.json), module [machine_learning](machine_learning/) |
| Chennani Soukaina | Structured Streaming | [transactions_clean](data/processed/transactions_clean/), [schémas et catégories](data/processed/README.md), module [streaming](streaming/) |
| Tirar Safia | Dashboard et intégration | [sales](data/processed/sales/), [customers](data/processed/customers/), [products](data/processed/products/), [analyses existantes](results/dataframe_analysis_report.json) et futurs résultats analytiques, module [dashboard](dashboard/) |

## Architecture et technologies

1. Le classeur UCI est téléchargé dans `data/raw/`. Ses deux feuilles sont converties dans un CSV unique.
2. PySpark analyse le CSV avec les RDD et les DataFrames Spark SQL. Les rapports JSON documentent la qualité et les règles retenues.
3. Le pipeline prépare les transactions et les référentiels, écrit les Parquet Snappy et les valide par relecture avant publication.
4. Les modules aval lisent les Parquet. Les technologies prévues sont Spark MLlib et NumPy pour le calcul, Structured Streaming pour le flux, Streamlit et Plotly pour le tableau de bord, Pandas et PyArrow pour ses tables et lectures locales, et pytest pour les tests.

## Installation sous Windows

Prérequis validés pour le pipeline : Python **3.12.10**, JDK **21**, Spark/PySpark **4.2.0**, PowerShell et Git. Pour régénérer les Parquet sous Windows, prévoir un environnement Hadoop local avec `winutils.exe` et `hadoop.dll` compatibles et accessibles. La lecture des exports existants suffit pour commencer les modules aval. [Installation PySpark](https://spark.apache.org/docs/4.2.0/api/python/getting_started/install.html)

Depuis la racine du projet, dans PowerShell :

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m pip check

$env:JAVA_HOME = Read-Host "Dossier du JDK 21, sans le sous-dossier bin"
$env:Path = "$(Join-Path $env:JAVA_HOME 'bin');$env:Path"
$env:PYSPARK_PYTHON = (Resolve-Path .\.venv\Scripts\python.exe).Path
$env:PYSPARK_DRIVER_PYTHON = $env:PYSPARK_PYTHON
java -version
.\.venv\Scripts\python.exe -c "import pyspark; print(pyspark.__version__)"
.\.venv\Scripts\python.exe test_spark.py
```

Le test affiche Spark **4.2.0** et trois lignes de démonstration. Pour activer le venv dans le shell, utiliser `.\.venv\Scripts\Activate.ps1`. Les commandes avec le chemin de l’interpréteur fonctionnent aussi sans activation.

Pour une distribution Spark externe, définir `SPARK_HOME` vers le dossier de **Spark 4.2.0** et ajouter son sous-dossier `bin` au `PATH`. Avec le Spark embarqué dans PySpark, laisser `SPARK_HOME` non défini dans ce terminal. Pour écrire les Parquet si Hadoop local est requis, définir `HADOOP_HOME` vers le dossier Hadoop et ajouter son sous-dossier `bin` au `PATH`. Dans VS Code, sélectionner l’interpréteur du venv parmi les configurations locales.

Le [requirements.txt](requirements.txt) fixe les dépendances directes des quatre modules. PySpark et openpyxl sont les deux bibliothèques tierces importées par les scripts de préparation. Psutil est un complément utilisé par PySpark lorsqu’il est disponible. Les neuf imports et la cohérence des dépendances ont été vérifiés dans un venv isolé sous Python 3.12.10. Pandas est fixé à la série 2.x, car PySpark a émis un avertissement avec Pandas 3.x.

Lors de cette validation, le téléchargement de PySpark s’est bloqué. PySpark 4.2.0 a été installé dans le venv à partir d’un paquet reconstruit depuis la distribution locale de même version. Les fichiers du paquet ont été vérifiés contre le manifeste de l’installation d’origine.

## Structure du projet

```text
data_engineering/    Téléchargement, conversion, analyses, préparation et export
data/processed/      Sept datasets Parquet et documentation des schémas
data/raw/            Classeur et CSV régénérés localement, ignorés par Git
results/             Rapports de contrôle et d’analyse
machine_learning/    Module de segmentation et de Machine Learning
streaming/           Module Structured Streaming
dashboard/           Module Streamlit et visualisations
tests/               Tests des modules
docs/                Documentation d’équipe
test_spark.py        Test manuel de l’environnement
requirements.txt     Dépendances directes par module
```

## Datasets Parquet disponibles

| Dataset | Lignes | Usage |
|---|---:|---|
| [transactions_clean](data/processed/transactions_clean/) | 1 033 036 | Historique dédupliqué, toutes catégories |
| [sales](data/processed/sales/) | 1 003 356 | Ventes positives de marchandises |
| [returns](data/processed/returns/) | 19 100 | Retours et annulations, montants signés |
| [other_transactions](data/processed/other_transactions/) | 10 580 | Ajustements, prix nuls et lignes invalides |
| [rfm_input](data/processed/rfm_input/) | 776 596 | Ventes positives avec client identifié, avant calcul RFM |
| [customers](data/processed/customers/) | 5 942 | Identifiants clients uniques |
| [products](data/processed/products/) | 5 131 | Codes produits uniques et descriptions de référence |

[Schémas, catégories et exemples de lecture](data/processed/README.md) · [Contrôles et tailles des fichiers](results/parquet_report.json)

### Résultats du Data Engineering

- Le CSV compte **1 067 371 lignes et 8 colonnes**. Les 10 indicateurs communs aux RDD et aux DataFrames concordent.
- La déduplication exacte a écarté **34 335 occurrences excédentaires**. La préparation a complété **3 805 descriptions** et conservé **226 760 ventes sans client identifié**.
- Le montant brut signé après déduplication est de **18 855 533,698 GBP**. Les ventes positives totalisent **19 643 778,307 GBP**. Les sept exports ont réussi **50 contrôles** avant et après relecture.

### Limites méthodologiques

Les doublons exacts peuvent correspondre à des achats répétés. Le fichier source ne contient pas d’identifiant unique de ligne. Les descriptions imputées suivent une règle de majorité documentée, et les identifiants clients absents restent nuls. Les catégories reflètent les règles du prétraitement. Dans cet export, les 19 100 lignes de `returns` sont des annulations. Décembre 2011 est incomplet. Le total des ventes positives précède toute définition du chiffre d’affaires net. `rfm_input` est une entrée du futur calcul RFM, dont le traitement des retours reste à définir.

Les vues `sales`, `returns` et `other_transactions` se répartissent les lignes de `transactions_clean`. Utiliser l’historique complet ou réunir ces trois vues une seule fois. `rfm_input` est inclus dans `sales`.

## Régénérer les données et les rapports

Depuis la racine, avec le venv activé et la configuration Java prête, lancer les commandes dans cet ordre :

```powershell
python data_engineering/download_dataset.py
python data_engineering/convert_dataset.py
python data_engineering/rdd_basics.py
python data_engineering/rdd_analysis.py
python data_engineering/exploration.py
python data_engineering/preprocessing.py
python data_engineering/dataframe_analysis.py
python data_engineering/save_parquet.py
```

Arrêter la séquence si une commande échoue. L’export final valide ses données en zone temporaire puis remplace les fichiers publiés. Le rapport d’analyse enregistre les chemins du CSV sous la forme relative `data/raw/online_retail_II.csv` dans les plans Spark. Avant de partager des rapports régénérés, vérifier qu’ils ne contiennent ni chemins absolus locaux ni secrets. Sous Windows, un `Access denied` peut apparaître à l’arrêt de la passerelle Java. Vérifier le code de sortie et la présence des artefacts validés.

## Collaboration Git

- Partir de `main` à jour et ouvrir une branche courte par tâche, par exemple `feat/dashboard-kpi` ou `fix/streaming-validation`. Soumettre une pull request avec les contrôles effectués.
- Garder une modification par sujet. Proposer et faire relire tout changement des règles de préparation ou toute régénération des Parquet avec le rapport correspondant.
- Avant le partage, vérifier `git status --short`, `git diff --cached --stat` et `git diff --cached`. Partager les scripts, rapports et 15 fichiers Parquet. Garder localement les données brutes, paramètres VS Code, environnements, checkpoints, journaux et secrets.
- Pour la première publication, l’équipe doit choisir le dépôt GitHub et configurer son remote. Vérifier `git remote -v` avant le premier envoi.
