"""Spark MLlib : lit la table HIVE fakenews.news_features (PIG -> HIVE -> Spark)."""
import json, sys, time
from pyspark.sql import SparkSession
from pyspark.ml import Pipeline
from pyspark.ml.feature import Tokenizer, StopWordsRemover, HashingTF, IDF, VectorAssembler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import MulticlassClassificationEvaluator

FRACTION = float(sys.argv[1]) if len(sys.argv) > 1 else 1.0   # pour la mesure de performance

NUM_FEATURES = ["text_len", "title_len", "word_count", "upper_ratio", "title_upper_ratio",
                "excl_cnt", "ques_cnt", "punct_ratio", "multi_punct",
                "sens_text", "sens_title", "sens_density",                         # features PIG
                "text_len_z", "excl_vs_avg", "title_upper_vs_avg", "sens_vs_avg"]  # features HIVE

spark = SparkSession.builder.appName("fakenews_rf").enableHiveSupport().getOrCreate()
t0 = time.time()

# 1. Lecture de la table produite par HIVE
df = spark.table("fakenews.news_features").na.drop(subset=["text"] + NUM_FEATURES)
if FRACTION < 1.0:
    df = df.sample(fraction=FRACTION, seed=42)
df = df.cache()
print("Articles lus depuis HIVE :", df.count())

train_df, test_df = df.randomSplit([0.8, 0.2], seed=42)

# 2. Pipeline MLlib (uniquement des algorithmes existants)
pipeline = Pipeline(stages=[
    Tokenizer(inputCol="text", outputCol="words"),
    StopWordsRemover(inputCol="words", outputCol="filtered"),
    HashingTF(inputCol="filtered", outputCol="tf", numFeatures=10000),
    IDF(inputCol="tf", outputCol="tfidf"),
    VectorAssembler(inputCols=["tfidf"] + NUM_FEATURES, outputCol="features"),
    RandomForestClassifier(featuresCol="features", labelCol="label", numTrees=50, seed=42),
])
t_train = time.time()
model = pipeline.fit(train_df)
train_seconds = time.time() - t_train

# 3. Évaluation
pred = model.transform(test_df).cache()
def ev(m):
    return MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction",
                                             metricName=m).evaluate(pred)

cm = {(int(r["label"]), int(r["prediction"])): r["count"]
      for r in pred.groupBy("label", "prediction").count().collect()}

metrics = {
    "accuracy": ev("accuracy"), "f1_score": ev("f1"),
    "precision": ev("weightedPrecision"), "recall": ev("weightedRecall"),
    "train_size": train_df.count(), "test_size": test_df.count(),
    "confusion_matrix": {
        "fake_predicted_fake": cm.get((0, 0), 0), "fake_predicted_real": cm.get((0, 1), 0),
        "real_predicted_fake": cm.get((1, 0), 0), "real_predicted_real": cm.get((1, 1), 0)},
    "train_seconds": round(train_seconds, 1),
    "total_seconds": round(time.time() - t0, 1),
    "spark_master": spark.sparkContext.master,
    "fraction": FRACTION,
}
print(json.dumps(metrics, indent=2))
with open("results/metrics.json" if FRACTION == 1.0 else f"results/metrics_{FRACTION}.json", "w") as f:
    json.dump(metrics, f, indent=2)
# 4. Sauvegarde du modèle complet sur HDFS (réutilisé pour la prédiction en direct)
if FRACTION == 1.0:
    model.write().overwrite().save("hdfs:///user/hadoop/fakenews/model_rf")
    print("Modèle sauvegardé sur HDFS : /user/hadoop/fakenews/model_rf")
spark.stop()