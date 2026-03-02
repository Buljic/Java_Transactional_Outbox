package com.example.outboxdemo.outbox;

import com.example.outboxdemo.domain.OutboxEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "outbox.publisher.type", havingValue = "kafka")
public class KafkaOutboxPublisher implements OutboxPublisher {

    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaOutboxPublisher.class);

    private final KafkaTemplate<String, String> kafkaTemplate;

    public KafkaOutboxPublisher(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @Override
    public void publish(OutboxEvent outboxEvent) {
        String topic = "outbox." + outboxEvent.getAggregateType();
        String key = outboxEvent.getAggregateId().toString();
        String value = outboxEvent.getPayloadJson();

        kafkaTemplate.send(topic, key, value).join();
        LOGGER.info("Published outbox event id={} to topic={} key={}",
                outboxEvent.getId(), topic, key);
    }
}
