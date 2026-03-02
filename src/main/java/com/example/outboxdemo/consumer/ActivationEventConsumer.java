package com.example.outboxdemo.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "outbox.publisher.type", havingValue = "kafka")
public class ActivationEventConsumer {

    private static final Logger LOGGER = LoggerFactory.getLogger(ActivationEventConsumer.class);

    @KafkaListener(topics = "outbox.activation_order", groupId = "outbox-demo-consumer")
    public void onActivationEvent(ConsumerRecord<String, String> record) {
        LOGGER.info(
                "Consumed outbox event: topic={}, partition={}, offset={}, key={}, value={}",
                record.topic(),
                record.partition(),
                record.offset(),
                record.key(),
                record.value()
        );
    }
}
