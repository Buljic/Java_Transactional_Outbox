package com.example.outboxdemo.outbox;

import com.example.outboxdemo.domain.OutboxEvent;
import com.example.outboxdemo.persistence.OutboxEventRepository;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OutboxDispatcherService {

    private static final Logger LOGGER = LoggerFactory.getLogger(OutboxDispatcherService.class);

    private final OutboxEventRepository outboxEventRepository;
    private final OutboxPublisher outboxPublisher;
    private final OutboxDispatcherProperties properties;
    private final Clock clock;

    public OutboxDispatcherService(
            OutboxEventRepository outboxEventRepository,
            OutboxPublisher outboxPublisher,
            OutboxDispatcherProperties properties,
            Clock clock
    ) {
        this.outboxEventRepository = outboxEventRepository;
        this.outboxPublisher = outboxPublisher;
        this.properties = properties;
        this.clock = clock;
    }

    @Transactional
    public int dispatchPendingEvents() {
        Instant now = Instant.now(clock);
        List<OutboxEvent> events = outboxEventRepository.lockNextPendingEvents(now, properties.getBatchSize());
        for (OutboxEvent event : events) {
            try {
                outboxPublisher.publish(event);
                event.markSent(now);
            } catch (Exception exception) {
                Instant nextAttemptAt = now.plus(calculateBackoff(event.getRetryCount() + 1));
                event.markRetry(nextAttemptAt);
                LOGGER.warn(
                        "Failed to publish outbox event id={}, retryCount={}, nextAttemptAt={}",
                        event.getId(),
                        event.getRetryCount(),
                        event.getNextAttemptAt(),
                        exception
                );
            }
        }
        return events.size();
    }

    private Duration calculateBackoff(int nextRetryCount) {
        long multiplier = 1L << Math.min(Math.max(nextRetryCount - 1, 0), 16);
        Duration delay = properties.getBaseBackoff().multipliedBy(multiplier);
        if (delay.compareTo(properties.getMaxBackoff()) > 0) {
            return properties.getMaxBackoff();
        }
        return delay;
    }
}
