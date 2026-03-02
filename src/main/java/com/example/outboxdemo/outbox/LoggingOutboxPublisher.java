package com.example.outboxdemo.outbox;

import com.example.outboxdemo.domain.OutboxEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "outbox.publisher.type", havingValue = "log", matchIfMissing = true)
public class LoggingOutboxPublisher implements OutboxPublisher {

    private static final Logger LOGGER = LoggerFactory.getLogger(LoggingOutboxPublisher.class);

    @Override
    public void publish(OutboxEvent outboxEvent) {
        LOGGER.info(
                "Publishing outbox event id={} type={} aggregateId={} payload={}",
                outboxEvent.getId(),
                outboxEvent.getEventType(),
                outboxEvent.getAggregateId(),
                outboxEvent.getPayloadJson()
        );
    }
}
