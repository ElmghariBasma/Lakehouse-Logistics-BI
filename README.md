 # 🚚 Projet Data Lakehouse Logistique

[![Technologies](https://img.shields.io/badge/Apache%20Iceberg-1.6.1-blue)](https://iceberg.apache.org/)
[![Spark](https://img.shields.io/badge/Apache%20Spark-3.5.0-orange)](https://spark.apache.org/)
[![Trino](https://img.shields.io/badge/Trino-435-red)](https://trino.io/)
[![Superset](https://img.shields.io/badge/Apache%20Superset-latest-yellow)](https://superset.apache.org/)
[![License](https://img.shields.io/badge/License-MIT-green)](LICENSE)

## 📖 Description

Projet de **Data Lakehouse** pour l'analyse logistique e-commerce combinant :

- **Flux batch** : commandes historiques (dataset Olist)
- **Flux streaming** : tracking colis en temps réel simulé

### Objectifs atteints

- ✅ Lakehouse avec Apache Iceberg
- ✅ UPSERT / MERGE sur les commandes
- ✅ Time Travel (snapshots Iceberg)
- ✅ Streaming simulé (tracking colis)
- ✅ Schéma en constellation (7 tables)
- ✅ Dashboard BI temps réel (Superset)

---

## 🏗️ Architecture
┌─────────────┐     ┌─────────────┐
│    CSV      │     │  Streaming  │
│  (Batch)    │     │ (Tracking)  │
└──────┬──────┘     └──────┬──────┘
       │                   │
       ▼                   ▼
┌─────────────────────────────┐
│           Spark             │
│    (Ingestion + UPSERT)     │
└─────────────┬───────────────┘
              │
              ▼
┌─────────────────────────────┐
│          Iceberg            │
│      (Format de table)      │
└─────────────┬───────────────┘
              │
              ▼
┌─────────────────────────────┐
│           MinIO             │
│       (Stockage S3)         │
└─────────────┬───────────────┘
              │
              ▼
┌─────────────────────────────┐
│           Trino             │
│       (Moteur SQL)          │
└─────────────┬───────────────┘
              │
              ▼
┌─────────────────────────────┐
│         Superset            │
│      (Dashboard BI)         │
└─────────────────────────────┘


---

## 📊 Dataset utilisé

**Brazilian E-Commerce Public Dataset by Olist**

| Table        | Lignes   |
|--------------|----------|
| orders       | 99 441   |
| customers    | 99 441   |
| order_items  | 112 650  |
| payments     | 103 886  |
| reviews      | 104 162  |
| products     | 32 951   |
| sellers      | 3 095    |
| **Total**    | **~556 000** |

---

## 🛠️ Technologies

| Technologie       | Version | Rôle                                      |
|-------------------|---------|-------------------------------------------|
| **Apache Iceberg**| 1.6.1   | Format de table (Time Travel, ACID)       |
| **Apache Spark**  | 3.5.0   | Moteur de traitement (ingestion, streaming)|
| **MinIO**         | latest  | Stockage S3 compatible (on-premise)       |
| **Trino**         | 435     | Moteur SQL distribué                      |
| **Superset**      | latest  | Dashboard BI                              |
| **Kafka**         | latest  | Message queue (streaming)                 |
| **Docker**        | -       | Conteneurisation                          |

---

## 🚀 Installation et démarrage

### Prérequis

- Docker et Docker Compose installés
- 8 Go RAM minimum
- 20 Go espace disque

### Cloner et démarrer

```bash
git clone https://github.com/ton-utilisateur/lakehouse-logistique.git
cd lakehouse-logistique
docker-compose up -d
```
### Accès aux interfaces

| Service         | URL                        | Identifiants              |
|-----------------|----------------------------|---------------------------|
| MinIO Console   | http://localhost:9001      | minioadmin / minioadmin123|
| Spark UI        | http://localhost:8088      | -                         |
| Trino UI        | http://localhost:8085      | -                         |
| Superset        | http://localhost:8089      | admin / admin             |

## 📁 Structure du projet
lakehouse-logistique/
├── docker-compose.yml          # Configuration Docker
├── Dockerfile.superset         # Build Superset avec driver Trino
├── jobs/                       # Scripts Spark
│   ├── 01_ingest_batch_v2.py   # Ingestion batch (Olist → Iceberg)
│   ├── 02_merge_upsert_v2.py   # UPSERT / MERGE
│   ├── 03_streaming_v2.py      # Streaming tracking colis
│   ├── 04_time_travel_v2.py    # Time Travel (snapshots)
│   └── 05_optimization_v2.py   # Z-order / Compaction
├── trino-catalog/
│   └── iceberg.properties      # Configuration Trino
├── jars/                       # JARs Spark (Iceberg, AWS)
└── data/                       # Données Olist (CSV)


---

## 📊 Résultats

### KPIs principaux

| Métrique          | Valeur      |
|-------------------|-------------|
| CA total          | 16M BRL     |
| Panier moyen      | 154 BRL     |
| Note moyenne      | 4.2/5       |
| Commandes livrées | ~96 000     |

### Snapshots Iceberg (Time Travel)

| Snapshot            | Opération  | Date                |
|---------------------|------------|---------------------|
| 1964948327490564769 | append     | 2026-05-02 15:12:11 |
| 7043073874957524780 | overwrite  | 2026-05-02 15:30:52 |
| 6385174374603450284 | overwrite  | 2026-05-02 15:34:37 |
| 8016989465171564898 | overwrite  | 2026-05-02 15:34:46 |
| 1974783242478589697 | overwrite  | 2026-05-02 15:34:52 |

### Performances

| Opération                        | Temps      |
|----------------------------------|------------|
| Ingestion totale (550k lignes)   | ~76 s      |
| Requête Trino (agrégation)       | <3 s       |
| Compression CSV → Parquet        | Facteur 8  |

---

## 📸 Captures d'écran

**Dashboard Superset**  
![Dashboard](docs/images/logistique-e-commerce_dashboard.jpg)

**MinIO Console**  
![MinIO](docs/images/minio.png)

---

## 🤝 Difficultés rencontrées et solutions

| Problème                          | Solution                              |
|-----------------------------------|---------------------------------------|
| Hive Metastore instable           | Migration vers Iceberg REST           |
| JARs Hadoop AWS manquants         | Téléchargement manuel des JARs        |
| Superset ne voit pas Trino        | Installation driver sqlalchemy-trino  |
| Perte des données au redémarrage  | Volumes Docker persistants            |

