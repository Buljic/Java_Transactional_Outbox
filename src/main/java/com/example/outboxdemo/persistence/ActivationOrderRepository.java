package com.example.outboxdemo.persistence;

import com.example.outboxdemo.domain.ActivationOrder;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ActivationOrderRepository extends JpaRepository<ActivationOrder, UUID> {
}
