#!/usr/bin/env bash
# Import MySQL (desinformation_db.historique_moderation) -> HDFS avec Sqoop 1.4.7
sqoop list-tables --connect jdbc:mysql://localhost/desinformation_db --username sqoopuser -P
sqoop import \
  --connect jdbc:mysql://localhost/desinformation_db \
  --username sqoopuser -P \
  --table historique_moderation \
  --target-dir /user/hadoop/sqoop_import/historique_moderation \
  --m 1
hdfs dfs -cat /user/hadoop/sqoop_import/historique_moderation/part-m-00000