package com.example.outboxdemo.outbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "outbox.dispatcher.enabled", havingValue = "true", matchIfMissing = true)
public class OutboxDispatcherScheduler {

    private static final Logger LOGGER = LoggerFactory.getLogger(OutboxDispatcherScheduler.class);

    private final OutboxDispatcherService dispatcherService;

    public OutboxDispatcherScheduler(OutboxDispatcherService dispatcherService) {
        this.dispatcherService = dispatcherService;
    }

    @Scheduled(fixedDelayString = "${outbox.dispatcher.fixed-delay:PT5S}")
    public void dispatch() {
        int processed = dispatcherService.dispatchPendingEvents();
        if (processed > 0) {
            LOGGER.info("Processed {} outbox event(s)", processed);
        }
    }
}
