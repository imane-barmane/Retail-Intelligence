# Dashboard Retail Intelligence

Depuis la racine du projet, dans un environnement Python 3.11 ou 3.12 :

```bash
python -m pip install -r dashboard/requirements.txt
python -m streamlit run dashboard/app.py
```

Ouvrir http://localhost:8501. Spark et MySQL ne sont pas nécessaires pour les vues historiques. Les dépendances originales de l'équipe restent inchangées. Les cinq vues utilisent les Parquet livrés; les filtres commerciaux recalculent les KPI sur les lignes de vente et de retour. La segmentation est historique et indépendante. L'export de l'explorateur porte sur la page affichée ou sur toutes les lignes filtrées sur demande.

Tests : `python -m pytest dashboard/test_data.py -q`.

Streaming : la page « Temps réel » lit les lots terminés de `data/streaming/output/batches/` et s'actualise toutes les 5 secondes. Elle affiche les KPI cumulés, le chiffre d'affaires par lot et la qualité du flux. Sans lot disponible, elle reste en attente, sans donnée fictive. Le flux n'est jamais additionné à l'historique. Lancement et contrat de sortie : [module streaming](../streaming/README.md).

Validation : compilation et tests unitaires des calculs réalisés dans l'environnement de livraison; lancement Streamlit et lecture Parquet à vérifier localement car les dépendances correspondantes ne sont pas disponibles dans cet environnement.
