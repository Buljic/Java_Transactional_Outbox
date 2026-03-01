package com.example.outboxdemo.domain;

import com.example.outboxdemo.persistence.ActivationOrderRepository;
import com.example.outboxdemo.persistence.IdempotencyKeyRepository;
import com.example.outboxdemo.persistence.OutboxEventRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class ActivationOrderService {

    private final ActivationOrderRepository activationOrderRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final IdempotencyKeyRepository idempotencyKeyRepository;
    private final ObjectMapper objectMapper;
    private final Clock clock;

    public ActivationOrderService(
            ActivationOrderRepository activationOrderRepository,
            OutboxEventRepository outboxEventRepository,
            IdempotencyKeyRepository idempotencyKeyRepository,
            ObjectMapper objectMapper,
            Clock clock
    ) {
        this.activationOrderRepository = activationOrderRepository;
        this.outboxEventRepository = outboxEventRepository;
        this.idempotencyKeyRepository = idempotencyKeyRepository;
        this.objectMapper = objectMapper;
        this.clock = clock;
    }

    @Transactional
    public ActivationCommandResult createActivationOrder(String idempotencyKey, String customerId, String msisdn) {
        Instant now = Instant.now(clock);
        int keyClaimed = idempotencyKeyRepository.claimKey(idempotencyKey, now);
        if (keyClaimed == 0) {
            return new ActivationCommandResult(loadExistingOrder(idempotencyKey), false);
        }

        ActivationOrder order = new ActivationOrder(customerId, msisdn, ActivationOrderStatus.CREATED);
        activationOrderRepository.save(order);

        OutboxEvent outboxEvent = new OutboxEvent(
                "activation_order",
                order.getId(),
                "ACTIVATION_ORDER_CREATED",
                toPayload(order, now),
                OutboxEventStatus.PENDING,
                now
        );
        outboxEventRepository.save(outboxEvent);

        int rowsUpdated = idempotencyKeyRepository.bindOrder(idempotencyKey, order.getId());
        if (rowsUpdated != 1) {
            throw new IllegalStateException("Failed to bind idempotency key to activation order");
        }

        return new ActivationCommandResult(order, true);
    }

    private ActivationOrder loadExistingOrder(String idempotencyKey) {
        UUID activationOrderId = idempotencyKeyRepository.findActivationOrderIdByKey(idempotencyKey)
                .orElseThrow(() -> new IllegalStateException("Idempotency key exists but has no activation order"));
        return activationOrderRepository.findById(activationOrderId)
                .orElseThrow(() -> new IllegalStateException("Activation order not found for idempotency key"));
    }

    private String toPayload(ActivationOrder order, Instant now) {
        try {
            return objectMapper.writeValueAsString(Map.of(
                    "activationOrderId", order.getId(),
                    "customerId", order.getCustomerId(),
                    "msisdn", order.getMsisdn(),
                    "status", order.getStatus().name(),
                    "createdAt", now.toString()
            ));
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("Failed to serialize outbox payload", exception);
        }
    }
}
