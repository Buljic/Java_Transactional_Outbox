package com.example.outboxdemo.api;

import com.example.outboxdemo.domain.ActivationOrder;
import java.time.Instant;
import java.util.UUID;

public record ActivationResponse(
        UUID id,
        String customerId,
        String msisdn,
        String status,
        Instant createdAt,
        Instant updatedAt
) {
    public static ActivationResponse from(ActivationOrder activationOrder) {
        return new ActivationResponse(
                activationOrder.getId(),
                activationOrder.getCustomerId(),
                activationOrder.getMsisdn(),
                activationOrder.getStatus().name(),
                activationOrder.getCreatedAt(),
                activationOrder.getUpdatedAt()
        );
    }
}
