package com.example.outboxdemo.outbox;

import com.example.outboxdemo.domain.OutboxEvent;

public interface OutboxPublisher {

    void publish(OutboxEvent outboxEvent);
}
