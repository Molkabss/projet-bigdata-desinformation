"""Prédiction en direct : Kafka -> Spark Structured Streaming -> modèle MLlib -> FAKE / REAL.

Usage (sur la VM) :
  spark-submit --master "local[*]" --driver-memory 4g \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.4 spark/stream_predict.py
"""
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from pyspark.ml import PipelineModel

MODEL_PATH = "hdfs:///user/hadoop/fakenews/model_rf"
TOPIC = "desinformation_articles"

# Même liste de mots que dans pig/clean_features.pig
SENS = ("breaking|shocking|shocked|unbelievable|outrageous|bombshell|exposed|scandal|disgusting|"
        "insane|stunning|incredible|horrifying|terrifying|hoax|conspiracy|wow|urgent|epic|destroys|"
        "destroyed|slams|slammed|busted|humiliated|meltdown|liar|crooked|traitor|treason|disaster|"
        "nightmare|hilarious|unreal|outrage|savage|brutal|crushed")


def pig_features(df):
    """Recalcule les mêmes features que PIG, pour un article qui arrive en direct."""
    def words(col):
        return F.split(F.trim(F.regexp_replace(F.lower(col), "[^a-z0-9\\s]", " ")), "\\s+")

    def n_sens(w):
        return F.size(F.filter(w, lambda x: x.rlike("^(" + SENS + ")$")))

    def count_chars(col, keep):
        return F.length(F.regexp_replace(col, keep, ""))

    df = (df.withColumn("pig_words", words(F.col("text")))
            .withColumn("pig_title_words", words(F.col("title")))
            .withColumn("text_len", F.length("text"))
            .withColumn("title_len", F.length("title"))
            .withColumn("word_count", F.size("pig_words"))
            .withColumn("upper_cnt", count_chars(F.col("text"), "[^A-Z]"))
            .withColumn("excl_cnt", count_chars(F.col("text"), "[^!]"))
            .withColumn("ques_cnt", count_chars(F.col("text"), "[^?]"))
            .withColumn("multi_punct", F.when(F.col("text").rlike("[!?]{2,}"), 1).otherwise(0))
            .withColumn("sens_text", n_sens(F.col("pig_words")))
            .withColumn("sens_title", n_sens(F.col("pig_title_words"))))
    return (df.withColumn("upper_ratio", F.col("upper_cnt") / F.greatest(F.col("text_len"), F.lit(1)))
              .withColumn("title_upper_ratio",
                          count_chars(F.col("title"), "[^A-Z]") / F.greatest(F.col("title_len"), F.lit(1)))
              .withColumn("punct_ratio",
                          (F.col("excl_cnt") + F.col("ques_cnt")) / F.greatest(F.col("text_len"), F.lit(1)))
              .withColumn("sens_density",
                          F.col("sens_text") * 100.0 / F.greatest(F.col("word_count"), F.lit(1))))


def hive_features(df, g):
    """Mêmes formules que la table HIVE news_features, avec les moyennes de stats_global."""
    return (df.withColumn("text_len_z", (F.col("text_len") - g["g_text_len"]) / g["s_text_len"])
              .withColumn("excl_vs_avg", F.col("excl_cnt") / (g["g_excl"] + 0.001))
              .withColumn("title_upper_vs_avg", F.col("title_upper_ratio") / (g["g_title_upper"] + 0.001))
              .withColumn("sens_vs_avg", F.col("sens_density") / (g["g_sens"] + 0.001)))


# probabilité de la classe 0 (FAKE) dans le vecteur de probabilités du modèle
proba_fake = F.udf(lambda v: float(v[0]), DoubleType())


def main():
    spark = SparkSession.builder.appName("fakenews_stream").enableHiveSupport().getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    model = PipelineModel.load(MODEL_PATH)                       # modèle entraîné par train_model.py
    g = spark.table("fakenews.stats_global").first().asDict()    # moyennes calculées par HIVE

    schema = StructType([StructField("title", StringType()), StructField("text", StringType())])

    articles = (spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", "localhost:9092")
                .option("subscribe", TOPIC)
                .option("startingOffsets", "latest")
                .load()
                .select(F.from_json(F.col("value").cast("string"), schema).alias("a"))
                .select(F.coalesce("a.title", F.lit("")).alias("title"),
                        F.coalesce("a.text", "a.title", F.lit("")).alias("text")))

    scored = model.transform(hive_features(pig_features(articles), g))

    result = scored.select(
        F.col("title"),
        F.when(F.col("prediction") == 0, "FAKE").otherwise("REAL").alias("verdict"),
        F.round(proba_fake("probability") * 100, 1).alias("proba_fake_%"))

    query = (result.writeStream.format("console")
             .option("truncate", False).outputMode("append").start())
    print(">>> En attente d'articles sur le topic", TOPIC, "...")
    query.awaitTermination()


if __name__ == "__main__":
    main()
