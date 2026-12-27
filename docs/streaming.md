# Structured Streaming

[Commandes et contrat de sortie](../streaming/README.md) · [Guide Data Engineering](data_engineering.md) · [Dashboard](../dashboard/README.md)

## Objectif

Le module suit des ventes au fil de leur arrivée : chiffre d'affaires, nombre de transactions et quantités vendues. Aucune source temps réel n'étant disponible, un simulateur rejoue les transactions de décembre 2011. Le traitement utilise Spark Structured Streaming, avec les mêmes règles de nettoyage que l'historique.

## Architecture

```text
transactions_clean → simulateur Python → fichiers JSON → job Spark → Parquet par lot → dashboard
                                                            ↕
                                                        checkpoint
```

1. **Simulateur.** Il lit `transactions_clean`, trie les factures par date et dépose un fichier JSON toutes les 5 secondes. Il ne transmet que huit champs bruts : ni le type de transaction, ni le montant.
2. **Job Spark.** Il surveille le dossier d'entrée et traite un fichier par micro-lot. Il nettoie les lignes, les classe et calcule une ligne d'indicateurs.
3. **Dashboard.** Il lit les lots terminés toutes les 5 secondes et affiche leur somme.

Les trois programmes sont indépendants et communiquent uniquement par fichiers. L'arrêt de l'un ne bloque pas les autres.

## Choix techniques

| Choix | Raison |
|---|---|
| Fichiers JSON plutôt que Kafka | Aucun serveur à installer. Structured Streaming suit les fichiers déjà lus grâce au checkpoint. |
| Fichier caché puis renommé | Spark ignore les noms commençant par un point. Il ne lit donc jamais un fichier incomplet. |
| Factures entières dans un fichier | Les factures distinctes sont comptées par lot. Une facture coupée serait comptée deux fois dans la somme. |
| Prix transmis en chaîne | La valeur décimale reste exacte jusqu'au type `decimal(11,3)`. |
| Mode PERMISSIVE | Une ligne illisible est comptée comme invalide au lieu d'arrêter le flux. |
| Fonctions de `preprocessing.py` | Les règles `normalize`, `classify` et `add_features` ne sont définies qu'à un seul endroit. |
| `foreachBatch` et écrasement par `batch_id` | Un lot rejoué remplace son résultat au lieu de s'y ajouter. |
| Un fichier par micro-lot | Chaque point de la courbe du dashboard correspond à un fichier déposé. |
| Déclenchement toutes les 2 secondes | Plus court que l'intervalle du simulateur, il permet de rattraper un retard. |

## Tolérance aux pannes

Pour chaque lot, Spark note dans le checkpoint les fichiers prévus, exécute le traitement, puis valide le lot. Si le job s'arrête entre l'écriture du résultat et la validation, Spark rejoue ce lot au redémarrage. Le résultat est réécrit dans le même dossier `batch_id=<N>`. Spark garantit ainsi au moins un traitement, et l'écrasement évite le double comptage.

La sortie et le checkpoint doivent provenir de la même exécution. Le job le vérifie au démarrage et s'arrête avec un message explicite dans le cas contraire.

## Résultats mesurés

Mesures du 27 décembre 2026 : Windows 11, processeur Intel Core i7-1255U, Python 3.12.15, JDK 21, PySpark 4.2.0 en mode `local[2]`.

### Exactitude

Rejeu complet de décembre 2011 en 11 lots de 100 factures, comparé aux valeurs de `transactions_clean` :

| Mesure | Flux | Référence |
|---|---:|---:|
| Chiffre d'affaires (GBP) | 614 490,920 | 614 490,920 |
| Transactions | 816 | 816 |
| Quantités vendues | 312 647 | 312 647 |
| Lignes de vente | 24 753 | 24 753 |
| Lignes de retour | 359 | 359 |
| Autres lignes | 135 | 135 |
| Lignes reçues | 25 247 | 25 247 |
| Montant des retours (GBP) | −205 089,270 | −205 089,270 |

Les mêmes totaux de ventes et de retours sont obtenus dans trois autres scénarios :

- ajout d'environ 5 % de lignes invalides, toutes comptées comme telles ;
- arrêt après quatre lots, puis reprise ;
- panne simulée après l'écriture d'un lot et avant sa validation.

### Durée de traitement

Essais avec des lots de 10 factures déposés toutes les 5 secondes :

| Essai | Lots | Moyenne | Maximum |
|---|---:|---:|---:|
| Job et simulateur, déclenchement 5 s | 14 | 2,56 s | 7,02 s |
| Job et simulateur, déclenchement 5 s, après reprise | 13 | 2,47 s | 6,56 s |
| Job et simulateur, déclenchement 2 s, 5 fichiers en attente au départ | 14 | 2,63 s | 8,08 s |
| Job, simulateur et dashboard, après reprise | 15 | 2,50 s | 7,27 s |
| Job, simulateur, dashboard et navigateur de contrôle | 11 | 3,52 s | 11,17 s |
| Démonstration courte lancée par `demo.ps1`, départ de zéro | 5 | 4,70 s | 11,98 s |

La moyenne reste sous les 5 secondes séparant deux fichiers. Le maximum dépasse ce seuil, et pèse davantage sur la moyenne quand l'essai est court. Lors d'une mesure détaillée sur huit lots de 30 factures, le premier a pris 7,1 s et les suivants entre 2,0 et 2,6 s.

Dans le troisième essai, l'attente entre le dépôt d'un fichier et son traitement a atteint 26,7 s, puis est redescendue à 4,6 s au quatorzième lot. Le job a donc rattrapé son retard pendant que le simulateur continuait.

### Affichage

Pendant un essai de 55 secondes, les indicateurs ont été relevés dans le navigateur sans recharger la page. Chaque relevé des trois indicateurs correspondait à la somme des premiers lots. L'affichage final était égal au total des 11 lots : 24 334,61 GBP, 66 transactions et 14 611 unités.

## Limites

- **Flux simulé.** Les ventes datent de 2011 et arrivent à un rythme choisi. Les écarts réels entre les ventes ne sont pas reproduits. Ces ventes figurent déjà dans l'historique : les additionner les compterait deux fois.
- **Données déjà nettoyées.** La source est dédupliquée et correctement typée. Les lignes invalides sont fabriquées par le simulateur, avec trois types d'erreurs seulement. Le job ne recherche pas les doublons.
- **Factures jamais coupées.** Le simulateur le garantit. Avec une source qui répartirait une facture sur plusieurs fichiers, la somme des transactions serait surestimée et il faudrait un comptage distinct sur tout le flux.
- **Panne simulée.** Le test provoque une erreur Python juste après l'écriture d'un lot. Une coupure de courant, un disque plein ou un checkpoint endommagé n'ont pas été testés.
- **Premier lot plus lent.** Il a pris entre 6,6 et 12,0 s selon les essais, le temps que Spark s'initialise. Il dépasse l'intervalle de 5 secondes et crée un court retard, rattrapé ensuite.
- **Une seule machine.** Spark fonctionne avec deux threads locaux et des fichiers locaux. Aucune mesure n'a été faite sur un cluster ni avec un volume important.
- **Durée des essais.** Aucun essai en continu n'a dépassé 80 secondes environ. Le mois complet a été rejoué avec de gros lots, sans délai entre les fichiers.
- **Fichiers de sortie.** Chaque lot crée un dossier. Une exécution très longue demanderait de les regrouper.
