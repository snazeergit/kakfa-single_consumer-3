# Kafka Messages (Spring Boot)

A small Spring Boot app that publishes plain text messages to the Kafka topic `msg_topic`. The `OrderProducer` sends each message without a key or an explicit partition, so Kafka's partitioner chooses the destination. The `OrderConsumer` is configured to consume from partition `1` only.

## Requirements

- Java 17+
- Maven 3.6+
- Docker

## Run it

1. Create a Docker network and start a local Kafka broker plus Kafka UI:

   ```bash
   docker network create kafka-net

   docker run -d --rm --name kafka \
     --network kafka-net \
     -p 19092:19092 \
     -e KAFKA_NODE_ID=1 \
     -e KAFKA_PROCESS_ROLES=broker,controller \
     -e KAFKA_LISTENERS=DOCKER://:9092,CONTROLLER://:9093,HOST://:19092 \
     -e KAFKA_ADVERTISED_LISTENERS=DOCKER://kafka:9092,HOST://localhost:19092 \
     -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=DOCKER:PLAINTEXT,CONTROLLER:PLAINTEXT,HOST:PLAINTEXT \
     -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
     -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka:9093 \
     -e KAFKA_INTER_BROKER_LISTENER_NAME=DOCKER \
     -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
     apache/kafka:4.4.0

   docker run -d --rm --name kafka-ui \
     --network kafka-net \
     -p 8081:8080 \
     -e KAFKA_CLUSTERS_0_NAME=local \
     -e KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS=kafka:9092 \
     provectuslabs/kafka-ui:latest
   ```

   The Spring app connects to `localhost:19092` by default. Override this with `KAFKA_BOOTSTRAP_SERVERS` if needed. 
   Kafka UI is at [http://localhost:8081](http://localhost:8081).

2. Start Spring Boot from the project directory:

   ```bash
   mvn spring-boot:run
   ```

3. Publish a message:

   ```bash
   curl -i -X POST http://localhost:8080/orders/Hi
   ```

   The endpoint sends the path value 100 times to `msg_topic` and returns `202 Accepted` with `Message created successfully`. Producer logs include the assigned partition and offset.

## Partitions and consumption

`KafkaTopicConfig` declares `msg_topic` with five partitions and one replica. 
 Kafka partition numbers start at zero, so partition `1` is the second partition. 
 The consumer subscribes only to partition `1`; records written to other partitions are not consumed by this listener.

The producer currently calls `send(topic, message)` without specifying a key or partition. 
Kafka therefore selects the partition. To ensure messages go to partition `1`, send with an explicit partition, for example:

```java
kafkaTemplate.send("msg_topic", 1, null, message);
```

The topic must already have at least two partitions. The `NewTopic` declaration creates the topic with five partitions when it is first created; if `msg_topic` already exists with fewer partitions, increase its partition count or recreate it for this local demo.

4. Stop the containers

```bash
docker stop kafka kafka-ui
docker network rm kafka-net
```
