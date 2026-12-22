# Couche décisionnelle MySQL

Depuis la racine du dépôt dans le terminal intégré VS Code, utiliser Python 3.12.10,
Java 21 et Spark 4.2.0. Voir [installation du pilote](../libs/README.md).
La base retail_intelligence sur localhost:3306 doit exister. Le compte retail_user
doit pouvoir lire les tables et leurs métadonnées, créer les tables absentes et
insérer les lignes nécessaires. La vérification seule utilise SELECT.
La connexion validée ne garantit pas les droits CREATE et INSERT.

Conserver les six dossiers Parquet et les rapports rdd_analysis, dataframe_analysis
et preprocessing dans leurs emplacements actuels. Aucun serveur MySQL n’est requis
pour ces deux contrôles locaux.

```powershell
python -m unittest discover -s tests -p test_mysql_integration.py
python data_engineering/mysql_integration.py --offline
```

## Premier chargement

```powershell
python data_engineering/mysql_integration.py
```

Saisir le mot de passe à l’invite masquée. Lancer un seul chargement à la fois.
Le script examine les six noms avant toute écriture et refuse une table existante.
Les tables InnoDB portent le commentaire retail_intelligence_v1. Chaque écriture
Spark utilise append et une seule partition. La clé primaire empêche les doublons.
Les six tables ne forment pas une transaction globale.

## Relecture ou reprise

```powershell
python data_engineering/mysql_integration.py --verify
python data_engineering/mysql_integration.py --resume
```

Choisir --verify pour contrôler sans écrire en base. Après une interruption,
--resume vérifie d’abord les tables non vides, crée les tables manquantes et
alimente les tables vides conformes portant le marqueur. Une table étrangère,
partiellement remplie ou différente des sources bloque la reprise. Dans ce cas,
faire examiner la différence par le responsable de la base. Aucun remplacement,
effacement ou rafraîchissement automatique des données existantes.

## Contrat des six tables

Les clés sont obligatoires. Les compteurs et quantités sont BIGINT, les montants
en GBP sont DECIMAL(24,3). Les textes utilisent utf8mb4_0900_bin.

| Table | Clé primaire | Autres colonnes | Lignes locales |
|---|---|---|---:|
| customers | customer_id VARCHAR(64) | Aucune, référentiel des clients identifiés | 5 942 |
| products | stock_code VARCHAR(64) | catalog_description VARCHAR(512) nullable | 5 131 |
| sales_summary | id BIGINT égal à 1 | ventes, retours_signes, net_commercial, panier_moyen, anonymes en GBP et commandes, acheteurs, lignes_anonymes, anomalies en compteurs | 1 |
| monthly_sales | mois VARCHAR(7) AAAA-MM | lignes, commandes, ventes, precedent, variation, variation_pct DECIMAL(24,2), dernier_jour DATE, incomplet BIGINT (0 ou 1) | 25 |
| country_sales | country VARCHAR(128) | commandes, quantite, ventes | 43 |
| product_sales | stock_code VARCHAR(64) | quantite, montant | 4 724 |

Les champs precedent, variation et variation_pct peuvent être NULL.
Décembre 2011 s’arrête au 9 inclus. Les ventes anonymes sont incluses dans les
KPI. Le net additionne ventes et retours signés, hors autres transactions.
Le panier divise les ventes par les factures distinctes. Les produits vendus
se joignent à products sur stock_code. Les effectifs indiqués décrivent les
Parquet actuels et ne sont pas imposés par le code.

Après succès JDBC, results/mysql_integration_report.json contient le mode,
les actions par table, les effectifs, les clés distinctes, les sommes décimales
en chaînes et le rapprochement produits. Les durées en secondes couvrent
l’écriture Spark hors création et la lecture matérialisée en cache hors comparaison.
Les contrôles comparent aussi le contenu ligne à ligne. Un échec ou --offline
laisse intact le dernier rapport réussi. Aucun mot de passe dans le rapport.
