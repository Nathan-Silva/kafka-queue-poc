#Teste Kafka Queue

docker exec -it kafka bash

cd /opt/kafka/bin

#producer:
./kafka-producer-perf-test.sh --topic T1 --producer-props bootstrap.servers=localhost:9092 --num-records 10000 --throughput 5 --payload-monotonic

#consumer comum que funciona:
./kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic T1 --group consumer-group1

#consumer que nao funciona:
./kafka-console-share-consumer.sh --bootstrap-server localhost:9092 --topic T1 --group share-group1

./kafka-topics.sh --create \
  --topic T1 \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1


./kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic __share_group_state --partitions 50 --replication-factor 1 --config cleanup.policy=compact

./kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic __share_group_metadata --partitions 1 --replication-factor 1 --config cleanup.policy=compact



./kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic __consumer_offsets


./kafka-topics.sh --bootstrap-server localhost:9092 --list

