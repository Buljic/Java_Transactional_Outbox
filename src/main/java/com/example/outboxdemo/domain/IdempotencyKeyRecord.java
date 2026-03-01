package com.example.outboxdemo.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.PrePersist;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "idempotency_key")
public class IdempotencyKeyRecord {

    @Id
    @Column(name = "key", nullable = false, updatable = false, length = 128)
    private String idempotencyKey;

    @Column(name = "activation_order_id")
    private UUID activationOrderId;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    protected IdempotencyKeyRecord() {
    }

    public IdempotencyKeyRecord(String idempotencyKey) {
        this.idempotencyKey = idempotencyKey;
    }

    @PrePersist
    void onCreate() {
        if (createdAt == null) {
            createdAt = Instant.now();
        }
    }

    public String getIdempotencyKey() {
        return idempotencyKey;
    }

    public UUID getActivationOrderId() {
        return activationOrderId;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }
}
