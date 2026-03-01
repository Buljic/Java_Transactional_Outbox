package com.example.outboxdemo.persistence;

import com.example.outboxdemo.domain.IdempotencyKeyRecord;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface IdempotencyKeyRepository extends JpaRepository<IdempotencyKeyRecord, String> {

    @Modifying
    @Query(value = """
            INSERT INTO idempotency_key(key, activation_order_id, created_at)
            VALUES (:key, NULL, :createdAt)
            ON CONFLICT (key) DO NOTHING
            """, nativeQuery = true)
    int claimKey(@Param("key") String key, @Param("createdAt") Instant createdAt);

    @Modifying
    @Query(value = """
            UPDATE idempotency_key
            SET activation_order_id = :activationOrderId
            WHERE key = :key
            """, nativeQuery = true)
    int bindOrder(@Param("key") String key, @Param("activationOrderId") UUID activationOrderId);

    @Query(value = "SELECT activation_order_id FROM idempotency_key WHERE key = :key", nativeQuery = true)
    Optional<UUID> findActivationOrderIdByKey(@Param("key") String key);
}
