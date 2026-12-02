package com.booking.kafkaorders.messaging;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class OrderProducer {
    private static final Logger log = LoggerFactory.getLogger(OrderProducer.class);
    private static final String TOPIC = "msg_topic";

    private final KafkaTemplate<String, String> kafkaTemplate;

    public OrderProducer(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void publish(String message) {
        kafkaTemplate.send(TOPIC, 1, null, message)
                .whenComplete((result, error) -> {
                    if (error != null) {
                        log.error("Failed to publish message {}", message, error);
                        return;
                    }
                    log.info(" Published message:  id= {} | topic={} | partition={} | offset={}",
                            message, result.getRecordMetadata().topic(),
                            result.getRecordMetadata().partition(), result.getRecordMetadata().offset());
                });
    }
}
