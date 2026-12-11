# Détection de la Désinformation — Projet Big Data Avancé

Pipeline Big Data (PIG → HIVE → Spark MLlib) enrichi par l'IA pour détecter si un article de presse est vrai ou faux.

## Sujet

Classification binaire (Fake / Real) d'articles de presse, avec un pipeline 100% open source (Apache) :
aucun modèle développé sur mesure — uniquement des algorithmes existants de Spark MLlib.

## Dataset

**Fake and Real News Dataset** (Kaggle)
https://www.kaggle.com/datasets/clmentbisaillon/fake-and-real-news-dataset

- ~44 000 articles, 2 fichiers (`Fake.csv` / `True.csv`)
- Colonnes : `title`, `text`, `subject`, `date`
- À télécharger manuellement depuis Kaggle et placer dans `data/` (non versionné, voir `.gitignore`)

## Architecture

```
Fake.csv + True.csv
  → prepare_dataset.py : fusion + ajout id/label → news.tsv
  → HDFS
  → PIG   : nettoyage, suppression des biais (marqueurs "(Reuters)"), feature engineering
  → HIVE  : table externe sur la sortie PIG + agrégats → table fakenews.news_features
  → SPARK MLlib : lit la table HIVE, TF-IDF + features PIG/HIVE → Random Forest → évaluation
  → Modèle sauvegardé sur HDFS

Prédiction en direct :
  article JSON → Kafka (topic desinformation_articles)
  → Spark Structured Streaming (mêmes features PIG/HIVE + modèle sauvegardé)
  → verdict FAKE / REAL + probabilité, affiché en direct

Ingestion complémentaire :
  MySQL → Sqoop → HDFS (historique de modération)
  logs de partage → Flume → HDFS (temps réel)
```

## Structure du repo

```
pig/        prepare_dataset.py (fusion CSV→TSV), clean_features.pig (nettoyage, feature engineering)
hive/       create_tables.hql (table externe sur la sortie PIG, agrégats, table de features)
spark/      train_model.py (entraînement, évaluation, sauvegarde du modèle)
            stream_predict.py (prédiction en direct depuis Kafka)
ingestion/  sqoop/, flume/, kafka/ : scripts et configuration réellement exécutés
scripts/    benchmark.sh (mesure de performance)
results/    metrics.json, stats.tsv, benchmark.txt
slides/     présentation finale (export)
data/       dataset brut (non versionné)
```

## Répartition des tâches

| Membre | Responsabilité |
|---|---|
| A | Dataset + PIG (préparation, nettoyage, feature engineering) |
| B | HIVE + Spark MLlib (tables, modélisation, évaluation) |
| A & B | Environnement, chargement HDFS initial, relecture finale |

## Lancer le pipeline

```
start-dfs.sh && start-yarn.sh
python3 pig/prepare_dataset.py
hdfs dfs -mkdir -p /user/hadoop/fakenews/raw
hdfs dfs -put -f data/news.tsv /user/hadoop/fakenews/raw/
pig -x mapreduce -param INPUT=/user/hadoop/fakenews/raw/news.tsv \
    -param OUTPUT=/user/hadoop/fakenews/clean -param STATS=/user/hadoop/fakenews/stats \
    -f pig/clean_features.pig
cp /usr/local/hive/conf/hive-site.xml /usr/local/spark/conf/   # Spark partage le metastore de HIVE
hive -f hive/create_tables.hql
spark-submit --master "local[*]" --driver-memory 4g spark/train_model.py
bash scripts/benchmark.sh      # mesure de performance
```

### Prédiction en direct (Kafka + Spark Structured Streaming)

Prérequis : Zookeeper et Kafka démarrés (voir `ingestion/kafka/demo.sh`), modèle entraîné.

Terminal 1 : lancer la prédiction
```
spark-submit --master "local[2]" --driver-memory 2g \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.4 spark/stream_predict.py
```

Terminal 2 : envoyer un article
```
/usr/local/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic desinformation_articles
{"title": "BREAKING: Shocking truth revealed!!!", "text": "You won't believe this insane scandal..."}
```
Le terminal 1 affiche le titre, le verdict FAKE / REAL et la probabilité de fake.

## Résultats obtenus

- Dataset nettoyé par PIG : 38 639 articles (sur 44 898 bruts), dont 17 449 fake et 21 190 real
- Modèle Random Forest (Spark MLlib, 50 arbres), entraîné sur la table HIVE `fakenews.news_features` :
  **94,72 % d'accuracy**, F1 = 0,947 (train 30 930 / test 7 709)
- Matrice de confusion : Fake→Fake 3 032, Fake→Real 397, Real→Fake 10, Real→Real 4 270
- Une première version, entraînée sans le nettoyage PIG, atteignait 98,52 %. Ce score était gonflé
  par les marqueurs « (Reuters) » présents dans presque tous les articles vrais, ce qui est une fuite de données.
  PIG les supprime : le modèle apprend alors le style du texte et non la source.
- Les articles Fake contiennent en moyenne 12x plus de points d'exclamation que les articles Real
- Benchmark Spark (`scripts/benchmark.sh`, VM 4 cœurs) : temps d'entraînement
  25 % : 150 s (1 cœur) / 160 s (4 cœurs) · 50 % : 232 s / 217 s · 100 % : 410 s / 414 s.
  4x plus de données ne coûtent que 2,7x plus de temps. Sur une seule VM, le parallélisme
  apporte peu : le gain réel de Spark viendrait d'un cluster de plusieurs machines.


## Ingestion : Sqoop, Flume, Kafka (implémentés et testés)

Tout tourne sur une VM Ubuntu 22.04 (Hadoop 3.3.6, Hive 3.1.3, Pig 0.17.0, Spark 3.3.4,
MySQL 8.0, Sqoop 1.4.7, Flume 1.11.0, Kafka 3.6.1).

- **Sqoop** : `bash ingestion/sqoop/import_historique.sh` → table MySQL `historique_moderation` importée sur HDFS (5 lignes)
- **Flume** : `flume-ng agent --conf /usr/local/flume/conf --conf-file ingestion/flume/flume_agent.conf --name agent1`
  → chaque ligne ajoutée à `shared_posts.log` est écrite en temps réel dans HDFS `/user/hadoop/flume_logs/`
- **Kafka** : `bash ingestion/kafka/demo.sh` → topic `desinformation_articles`, 3 articles JSON produits puis consommés
