package com.example.outboxdemo.config;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

@Configuration
@ConditionalOnProperty(name = "outbox.publisher.type", havingValue = "kafka")
@Import(KafkaAutoConfiguration.class)
public class KafkaConfig {
}
