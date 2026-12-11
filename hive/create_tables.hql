-- =====================================================
-- Détection de la Désinformation — Requêtes HIVE
-- Rôle : transformer le résultat de PIG en tables structurées
-- et produire des agrégats qui deviennent des features
-- supplémentaires pour Spark MLlib.
-- =====================================================

-- 1. Création de la table externe à partir du résultat nettoyé (sortie de PIG)
CREATE DATABASE IF NOT EXISTS fakenews;
USE fakenews;

DROP TABLE IF EXISTS news_cleaned;
CREATE EXTERNAL TABLE news_cleaned (
  id INT, label INT, subject STRING, pub_year INT, pub_month STRING,
  text_len INT, title_len INT, word_count INT,
  upper_cnt INT, upper_ratio DOUBLE, title_upper_ratio DOUBLE,
  excl_cnt INT, ques_cnt INT, punct_ratio DOUBLE, multi_punct INT,
  sens_text INT, sens_title INT, sens_density DOUBLE,
  title STRING, text STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
LOCATION '/user/hadoop/fakenews/clean';

-- 2. Répartition Fake/Real par catégorie (subject)
--    Utile pour comprendre si certains sujets sont plus touchés par la désinformation
SELECT subject, label, COUNT(*) AS count
FROM news_cleaned
GROUP BY subject, label
ORDER BY subject, label;

-- 3. Moyennes des features par label (fake=0, real=1)
--    Ces agrégats deviennent des features de référence pour le modèle Spark MLlib
SELECT
    label,
    AVG(text_len)       AS avg_text_len,
    AVG(title_len)      AS avg_title_len,
    AVG(excl_cnt) AS avg_exclamation,
    AVG(word_count)        AS avg_word_count,
    COUNT(*)                AS total
FROM news_cleaned
GROUP BY label;

-- 4. Score moyen de ponctuation excessive par catégorie
--    Permet d'identifier les catégories les plus "sensationnalistes"
SELECT
    subject,
    AVG(excl_cnt) AS avg_exclamation,
    COUNT(*) AS total
FROM news_cleaned
GROUP BY subject
ORDER BY avg_exclamation DESC;

-- 5. Moyennes globales du corpus (sans le label : pas de fuite)
DROP TABLE IF EXISTS stats_global;
CREATE TABLE stats_global AS
SELECT AVG(text_len) AS g_text_len, STDDEV_POP(text_len) AS s_text_len,
       AVG(excl_cnt) AS g_excl,
       AVG(title_upper_ratio) AS g_title_upper,
       AVG(sens_density) AS g_sens
FROM news_cleaned;

-- 6. Table finale lue par Spark : features PIG + features calculées par HIVE
DROP TABLE IF EXISTS news_features;
CREATE TABLE news_features AS
SELECT n.id, n.label, n.text,
       n.text_len, n.title_len, n.word_count, n.upper_ratio, n.title_upper_ratio,
       n.excl_cnt, n.ques_cnt, n.punct_ratio, n.multi_punct,
       n.sens_text, n.sens_title, n.sens_density,
       (n.text_len - g.g_text_len) / g.s_text_len          AS text_len_z,
       n.excl_cnt / (g.g_excl + 0.001)                     AS excl_vs_avg,
       n.title_upper_ratio / (g.g_title_upper + 0.001)     AS title_upper_vs_avg,
       n.sens_density / (g.g_sens + 0.001)                 AS sens_vs_avg
FROM news_cleaned n CROSS JOIN stats_global g;



-- =====================================================