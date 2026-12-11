#!/usr/bin/env bash
# Kafka 3.6.1 + Zookeeper : topic desinformation_articles, producer -> consumer
cd /usr/local/kafka
bin/zookeeper-server-start.sh -daemon config/zookeeper.properties; sleep 5
bin/kafka-server-start.sh -daemon config/server.properties; sleep 10
bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic desinformation_articles --partitions 1 --replication-factor 1
printf '%s\n' '{"id":1,"title":"BREAKING: shocking truth revealed!!!","source":"twitter"}' \
              '{"id":2,"title":"Senate passes budget bill","source":"reuters"}' \
              '{"id":3,"title":"You will not believe what happened next!","source":"facebook"}' \
  | bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic desinformation_articles
bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic desinformation_articles --from-beginning --timeout-ms 10000