# Module Machine Learning : segmentation client (RFM + K-means)

## Exécution
1. `python machine_learning/rfm.py` : calcule Recency, Frequency, Monetary par client.
2. `python machine_learning/segmentation.py` : pipeline MLlib, K-means, sauvegardes.
3. `python -m pytest machine_learning/test_segmentation.py` : test des résultats.

## Données et méthode
- Entrée : `data/processed/rfm_input` (ventes valides, clients identifiés, 776 596 lignes).
- Résultat : 5 852 clients.
- Date de référence : lendemain de la dernière transaction.
- Recency : jours depuis le dernier achat. Frequency : nombre de factures distinctes. Monetary : somme des montants.
- Retours : ignorés, car `rfm_input` ne contient que des ventes valides.
- Prétraitement : `log1p` (distributions très asymétriques, monetary max 580 987), puis `VectorAssembler` et `StandardScaler`.
- Modèle : K-means (seed 42) dans un `Pipeline` MLlib.

## Choix de K
| K | 2 | 3 | 4 | 5 | 6 | 7 | 8 |
|---|---|---|---|---|---|---|---|
| Silhouette | 0,626 | 0,506 | 0,536 | 0,494 | 0,503 | 0,484 | 0,444 |

K=2 a le meilleur score mais sépare seulement actifs et inactifs. K=4 est retenu : meilleur score parmi les valeurs donnant des segments exploitables.

## Segments
| Segment | Clients | Recency | Frequency | Monetary | Interprétation |
|---|---|---|---|---|---|
| Champions | 1 108 | 25,7 | 19,9 | 11 023 | Achats fréquents, récents, plus gros montants |
| A risque | 1 442 | 206,6 | 5,5 | 2 168 | Bons clients inactifs depuis ~7 mois |
| Nouveaux | 1 248 | 29,4 | 3,0 | 818 | Récents, peu de commandes |
| Perdus | 2 054 | 395,2 | 1,4 | 345 | Un achat, il y a plus d'un an |

Les Champions représentent environ 71 % du montant total (12,2 M sur 17,1 M).

## Fichiers produits (`machine_learning/resultats/`)
- `rfm_features` : customer_id, recency, frequency, monetary.
- `segments_clients` : customer_id, recency, frequency, monetary, segment, nom_segment.
- `profil_segments` : segment, nom_segment, nb_clients, recency_moy, frequency_moy, monetary_moy, monetary_total.
- `modele_kmeans` : pipeline MLlib sauvegardé.

## Dépendance ajoutée
- pytest (tests).