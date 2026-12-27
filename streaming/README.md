# Structured Streaming

Un simulateur rejoue des ventes d'Online Retail II sous forme de fichiers JSON. Un job Spark Structured Streaming les nettoie, calcule les indicateurs de chaque lot et les écrit en Parquet. La page « Temps réel » du [dashboard](../dashboard/README.md) les affiche.

[Architecture détaillée, résultats mesurés et limites](../docs/streaming.md)

## Architecture

```text
data/processed/transactions_clean
  → simulator.py            un fichier JSON toutes les 5 secondes, factures entières
  → data/streaming/input/   batch_00001.json, batch_00002.json, ...
  → stream_processing.py    nettoyage, classification, agrégats par lot
      ├─ checkpoints/streaming/                        progression de Spark
      └─ data/streaming/output/batches/batch_id=<N>/   une ligne Parquet par lot
           → dashboard, page « Temps réel »
```

| Fichier | Rôle |
|---|---|
| [simulator.py](simulator.py) | Dépose les lots JSON |
| [stream_processing.py](stream_processing.py) | Traite le flux avec Spark |
| [demo.ps1](demo.ps1) | Lance la démonstration complète sous Windows |
| [data/streaming/samples/](../data/streaming/samples/) | Cinq lots JSON d'exemple, dont quelques lignes volontairement invalides |

Les dossiers d'entrée, de sortie et de checkpoint sont régénérables et ignorés par Git.

## Démonstration sous Windows

Prérequis : l'[installation du projet](../README.md#installation-sous-windows), avec `JAVA_HOME` vers un JDK 21 et `HADOOP_HOME` vers un dossier contenant `bin\winutils.exe` et `bin\hadoop.dll`. Spark en a besoin pour écrire les Parquet et le checkpoint. Un fichier `env.ps1` placé à la racine et non versionné peut définir ces variables : le script le charge s'il existe.

Depuis la racine du projet, dans PowerShell :

```powershell
.\streaming\demo.ps1            # nettoie tout, puis lance la démonstration
.\streaming\demo.ps1 -Reprise   # conserve tout et continue
```

Si PowerShell refuse d'exécuter le script : `powershell -ExecutionPolicy Bypass -File streaming\demo.ps1`.

Le script ouvre trois fenêtres, dans l'ordre : job Spark, dashboard, simulateur. Ouvrir ensuite http://localhost:8501, page « Temps réel ». Ctrl+C arrête chaque programme. L'option `-InvalidRate` règle la proportion de lignes invalides, 0.05 par défaut.

## Lancement manuel

Avec le venv activé, dans trois terminaux et dans cet ordre :

```sh
python streaming/stream_processing.py
python -m streamlit run dashboard/app.py
python streaming/simulator.py
```

| Option du simulateur | Effet | Défaut |
|---|---|---|
| `--interval` | Secondes entre deux lots | 5 |
| `--invoices-per-batch` | Factures par lot | 10 |
| `--max-batches` | Nombre maximal de lots | sans limite |
| `--start`, `--end` | Période rejouée, jours inclus | décembre 2011 |
| `--invalid-rate` | Proportion de lignes invalides ajoutées, de 0 à 1 | 0 |
| `--reset` | Supprime les lots déposés et recommence | |

| Option du job | Effet | Défaut |
|---|---|---|
| `--trigger-interval` | Secondes entre deux déclenchements | 2 |
| `--once` | Traite les fichiers présents puis s'arrête | |
| `--reset` | Supprime ensemble la sortie et le checkpoint | |

**Repartir de zéro.** Utiliser `--reset` sur le simulateur **et** sur le job, en nettoyant l'entrée avant de lancer le job. Sinon, le job relit les anciens fichiers, puis ignore les nouveaux qui portent le même nom. `demo.ps1` s'en charge.

## Contrat de sortie

Chaque dossier `batch_id=<N>` contient une seule ligne. Lire seulement les dossiers qui contiennent `_SUCCESS`. Les totaux du flux sont la somme des lots.

| Colonne | Type Spark | Définition |
|---|---|---|
| `chiffre_affaires` | decimal(32,3) | Somme de `amount` des lignes `sale`, en GBP |
| `nb_transactions` | bigint | Factures distinctes parmi les lignes `sale` |
| `quantites_vendues` | bigint | Somme de `quantity` des lignes `sale` |
| `lignes_recues` | bigint | Toutes les lignes du lot |
| `lignes_vente` | bigint | Lignes `sale` |
| `lignes_retour` | bigint | Lignes `cancellation` et `return` |
| `lignes_autres` | bigint | Lignes `adjustment` et `zero_price` |
| `lignes_invalides` | bigint | Lignes illisibles ou incomplètes, tests et quantités nulles |
| `montant_retours` | decimal(32,3) | Somme signée des annulations et retours, en GBP |
| `date_min`, `date_max` | timestamp | Période des lignes non invalides, vide si le lot n'en contient aucune |
| `traite_le` | timestamp | Heure de traitement, UTC |

`lignes_recues = lignes_vente + lignes_retour + lignes_autres + lignes_invalides`. Les sommes valent 0, jamais null, quand un lot ne contient aucune vente.

## Reprise

- **Simulateur** : il relit les lots déjà déposés et n'envoie que les factures manquantes.
- **Job** : Spark reprend après le dernier lot validé dans le checkpoint. Un lot écrit mais non validé est rejoué et écrase son propre dossier, sans double comptage.
- **Contrôle au démarrage** : si la sortie et le checkpoint ne se correspondent pas, le job s'arrête et conseille `--reset`.

## Tests

```sh
python -m pytest -q tests/test_streaming.py
```

Les 30 tests utilisent des dossiers temporaires. Ils demandent Java et, sous Windows, Hadoop local. Compter quelques minutes.

## Limites

Le flux est simulé et s'exécute sur une seule machine. Le nombre de transactions suppose qu'une facture n'est jamais coupée entre deux fichiers. Le premier lot après un démarrage est plus lent que les suivants. Voir [toutes les limites](../docs/streaming.md#limites).

Sous Windows, des messages `ERROR: The process with PID ...` peuvent apparaître à la fermeture de Spark. Ils sont sans effet sur les résultats.
