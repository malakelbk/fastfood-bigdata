# Tableau de bord FastFood.ma (Streamlit)

Une page web en 3 onglets qui lit les résultats **déjà calculés par Spark** dans MinIO. Aucun job Spark n'est relancé.

| Onglet | Données lues | Contenu |
|---|---|---|
| Batch (jalon 1) | `lake/silver/orders_history` (Parquet) | KPI, CA et panier moyen par ville, top 10 restaurants, CA par catégorie |
| Graphe | même table | réseau clients → restaurants interactif d'une ville : taille = PageRank, couleur = composante (petits groupes R-9xx en rouge), classement PageRank face aux livraisons |
| Streaming (jalon 2) | `lake/gold/kpi_city_10min` (Delta Lake) | commandes et CA par ville et par fenêtre de 10 min, historique Delta, bouton Rafraîchir |

Le PageRank (resetProbability 0.15, 10 itérations, comme GraphFrames) et les composantes connexes sont recalculés en Python sur les arêtes clients → restaurants livrées, en quelques secondes.

## Installation (une seule fois, PowerShell)

```powershell
cd C:\Users\Lenovo\Desktop\fastfood-bigdata\frontend
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

Si PowerShell refuse `Activate.ps1`, lancer d'abord : `Set-ExecutionPolicy -Scope Process Bypass`.

## Lancement

1. Démarrer la plateforme : `docker compose up -d` à la racine du dépôt (MinIO doit répondre sur http://localhost:9001).
2. Lancer le tableau de bord :

```powershell
cd C:\Users\Lenovo\Desktop\fastfood-bigdata\frontend
.\.venv\Scripts\Activate.ps1
streamlit run dashboard.py
```

La page s'ouvre sur http://localhost:8501.

Pour l'onglet Streaming, laisser tourner le producteur en mode Kafka et le notebook `06_pipeline.ipynb`, puis cliquer sur **Rafraîchir**.

## Secours le jour J

Si MinIO n'est pas démarré, choisir **Fichiers locaux data/** dans la barre latérale : les onglets Batch et Graphe sont alors calculés à partir de `data/orders_history.jsonl` et `data/restaurants.json` (même traitement que le notebook 03). L'onglet Streaming a besoin de MinIO.

## Configuration

Les valeurs par défaut sont celles du `docker-compose.yml`. Elles se changent par variables d'environnement : `MINIO_ENDPOINT` (`localhost:9000`), `MINIO_USER` et `MINIO_PASSWORD` (`minioadmin`), `LAKE_BUCKET` (`lake`).
