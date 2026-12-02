package com.booking.kafkaorders.messaging;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.TopicPartition;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class OrderConsumer {
    private static final Logger log = LoggerFactory.getLogger(OrderConsumer.class);

    @KafkaListener(topics = "msg_topic", topicPartitions = @TopicPartition(topic = "msg_topic", partitions = {"1"}))
    public void consume(String msg,
                        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                        @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                        @Header(KafkaHeaders.OFFSET) long offset,
                        @Header(KafkaHeaders.RECEIVED_TIMESTAMP) long receivedTimestamp) {
        log.info("Consumed order:   id= {} | topic={} | partition={} | offset={} | item={} | quantity={} | createdAt={} | receivedTimestamp={}",
                 topic, partition, offset,  receivedTimestamp);
    }
}
