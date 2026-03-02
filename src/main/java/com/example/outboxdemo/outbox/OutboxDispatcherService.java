package com.example.outboxdemo.outbox;

import com.example.outboxdemo.domain.OutboxEvent;
import com.example.outboxdemo.persistence.OutboxEventRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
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

    private final Counter dispatchedCounter;
    private final Counter failedCounter;
    private final Counter retriedCounter;
    private final DistributionSummary batchSizeSummary;

    public OutboxDispatcherService(
            OutboxEventRepository outboxEventRepository,
            OutboxPublisher outboxPublisher,
            OutboxDispatcherProperties properties,
            Clock clock,
            MeterRegistry meterRegistry
    ) {
        this.outboxEventRepository = outboxEventRepository;
        this.outboxPublisher = outboxPublisher;
        this.properties = properties;
        this.clock = clock;
        this.dispatchedCounter = Counter.builder("outbox.events.dispatched")
                .description("Events successfully sent")
                .register(meterRegistry);
        this.failedCounter = Counter.builder("outbox.events.failed")
                .description("Events permanently failed after max retries")
                .register(meterRegistry);
        this.retriedCounter = Counter.builder("outbox.events.retried")
                .description("Events scheduled for retry")
                .register(meterRegistry);
        this.batchSizeSummary = DistributionSummary.builder("outbox.dispatcher.batch.size")
                .description("Number of events processed per dispatch cycle")
                .register(meterRegistry);
    }

    @Transactional
    public int dispatchPendingEvents() {
        Instant now = Instant.now(clock);
        List<OutboxEvent> events = outboxEventRepository.lockNextPendingEvents(now, properties.getBatchSize());
        for (OutboxEvent event : events) {
            try {
                outboxPublisher.publish(event);
                event.markSent(now);
                dispatchedCounter.increment();
            } catch (Exception exception) {
                int nextRetryCount = event.getRetryCount() + 1;
                if (nextRetryCount >= properties.getMaxRetries()) {
                    event.markFailed(now);
                    failedCounter.increment();
                    LOGGER.error(
                            "Outbox event id={} permanently failed after {} retries",
                            event.getId(), nextRetryCount, exception
                    );
                } else {
                    Instant nextAttemptAt = now.plus(calculateBackoff(nextRetryCount));
                    event.markRetry(nextAttemptAt);
                    retriedCounter.increment();
                    LOGGER.warn(
                            "Failed to publish outbox event id={}, retryCount={}, nextAttemptAt={}",
                            event.getId(),
                            event.getRetryCount(),
                            event.getNextAttemptAt(),
                            exception
                    );
                }
            }
        }
        batchSizeSummary.record(events.size());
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
