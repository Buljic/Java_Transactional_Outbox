package com.example.outboxdemo;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.example.outboxdemo.domain.OutboxEventStatus;
import com.example.outboxdemo.outbox.OutboxDispatcherService;
import com.example.outboxdemo.persistence.ActivationOrderRepository;
import com.example.outboxdemo.persistence.IdempotencyKeyRepository;
import com.example.outboxdemo.persistence.OutboxEventRepository;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Bean;
import org.springframework.http.MediaType;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import static org.awaitility.Awaitility.await;

@Testcontainers
@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test-kafka")
class KafkaIntegrationTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:18")
            .withDatabaseName("outbox_demo")
            .withUsername("outbox")
            .withPassword("outbox");

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.7.0"));

    @DynamicPropertySource
    static void configure(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.autoconfigure.exclude", () -> "");
    }

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private OutboxDispatcherService outboxDispatcherService;

    @Autowired
    private ActivationOrderRepository activationOrderRepository;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private IdempotencyKeyRepository idempotencyKeyRepository;

    @Autowired
    private TestKafkaConsumer testKafkaConsumer;

    @AfterEach
    void cleanup() {
        idempotencyKeyRepository.deleteAllInBatch();
        outboxEventRepository.deleteAllInBatch();
        activationOrderRepository.deleteAllInBatch();
        testKafkaConsumer.clear();
    }

    @Test
    void publishesEventToKafkaAndConsumerReceivesIt() throws Exception {
        String payload = objectMapper.writeValueAsString(Map.of(
                "customerId", "kafka-customer",
                "msisdn", "48555666777"
        ));

        MvcResult result = mockMvc.perform(post("/api/activations")
                        .header("Idempotency-Key", "idem-kafka-" + UUID.randomUUID())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isCreated())
                .andReturn();

        JsonNode response = objectMapper.readTree(result.getResponse().getContentAsString());
        String orderId = response.get("id").asText();

        outboxDispatcherService.dispatchPendingEvents();

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            assertThat(testKafkaConsumer.getRecords()).isNotEmpty();
        });

        ConsumerRecord<String, String> record = testKafkaConsumer.getRecords().getFirst();
        assertThat(record.topic()).isEqualTo("outbox.activation_order");
        assertThat(record.key()).isEqualTo(orderId);

        JsonNode eventPayload = objectMapper.readTree(record.value());
        assertThat(eventPayload.get("customerId").asText()).isEqualTo("kafka-customer");
        assertThat(eventPayload.get("msisdn").asText()).isEqualTo("48555666777");

        assertThat(outboxEventRepository.findAll().getFirst().getStatus())
                .isEqualTo(OutboxEventStatus.SENT);
    }

    @TestConfiguration
    static class KafkaTestConfig {

        @Bean
        TestKafkaConsumer testKafkaConsumer() {
            return new TestKafkaConsumer();
        }
    }

    static class TestKafkaConsumer {

        private final CopyOnWriteArrayList<ConsumerRecord<String, String>> records = new CopyOnWriteArrayList<>();

        @KafkaListener(topics = "outbox.activation_order", groupId = "test-consumer")
        void onMessage(ConsumerRecord<String, String> record) {
            records.add(record);
        }

        CopyOnWriteArrayList<ConsumerRecord<String, String>> getRecords() {
            return records;
        }

        void clear() {
            records.clear();
        }
    }
}
