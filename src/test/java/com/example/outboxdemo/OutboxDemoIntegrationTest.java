package com.example.outboxdemo;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.example.outboxdemo.domain.OutboxEvent;
import com.example.outboxdemo.domain.OutboxEventStatus;
import com.example.outboxdemo.outbox.OutboxDispatcherService;
import com.example.outboxdemo.outbox.OutboxPublisher;
import com.example.outboxdemo.persistence.ActivationOrderRepository;
import com.example.outboxdemo.persistence.IdempotencyKeyRepository;
import com.example.outboxdemo.persistence.OutboxEventRepository;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
class OutboxDemoIntegrationTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:18")
            .withDatabaseName("outbox_demo")
            .withUsername("outbox")
            .withPassword("outbox");

    @DynamicPropertySource
    static void configurePostgres(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private ActivationOrderRepository activationOrderRepository;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private IdempotencyKeyRepository idempotencyKeyRepository;

    @Autowired
    private OutboxDispatcherService outboxDispatcherService;

    @Autowired
    private FailingTestPublisher failingTestPublisher;

    @AfterEach
    void cleanup() {
        idempotencyKeyRepository.deleteAllInBatch();
        outboxEventRepository.deleteAllInBatch();
        activationOrderRepository.deleteAllInBatch();
        failingTestPublisher.reset();
    }

    @Test
    void createsOrderAndOutboxAtomically() throws Exception {
        JsonNode response = createActivation("idem-" + UUID.randomUUID(), "customer-1", "48123123123", 201);
        UUID createdOrderId = UUID.fromString(response.get("id").asText());

        assertThat(activationOrderRepository.count()).isEqualTo(1);
        assertThat(outboxEventRepository.count()).isEqualTo(1);

        OutboxEvent outboxEvent = outboxEventRepository.findAll().getFirst();
        assertThat(outboxEvent.getAggregateId()).isEqualTo(createdOrderId);
        assertThat(outboxEvent.getStatus()).isEqualTo(OutboxEventStatus.PENDING);
        assertThat(idempotencyKeyRepository.count()).isEqualTo(1);
    }

    @Test
    void returnsExistingOrderForSameIdempotencyKey() throws Exception {
        String idemKey = "idem-" + UUID.randomUUID();

        JsonNode first = createActivation(idemKey, "customer-2", "48123456789", 201);
        JsonNode second = createActivation(idemKey, "customer-2", "48123456789", 200);

        assertThat(second.get("id").asText()).isEqualTo(first.get("id").asText());
        assertThat(activationOrderRepository.count()).isEqualTo(1);
        assertThat(outboxEventRepository.count()).isEqualTo(1);
        assertThat(idempotencyKeyRepository.count()).isEqualTo(1);
    }

    @Test
    void dispatcherRetriesAfterFailureThenMarksSent() throws Exception {
        createActivation("idem-" + UUID.randomUUID(), "customer-3", "48111222333", 201);
        OutboxEvent event = outboxEventRepository.findAll().getFirst();
        UUID eventId = event.getId();

        failingTestPublisher.failNextPublishes(1);
        int firstProcessed = outboxDispatcherService.dispatchPendingEvents();

        assertThat(firstProcessed).isEqualTo(1);
        OutboxEvent afterFirstAttempt = outboxEventRepository.findById(eventId).orElseThrow();
        assertThat(afterFirstAttempt.getStatus()).isEqualTo(OutboxEventStatus.PENDING);
        assertThat(afterFirstAttempt.getRetryCount()).isEqualTo(1);
        assertThat(afterFirstAttempt.getSentAt()).isNull();
        assertThat(afterFirstAttempt.getNextAttemptAt()).isAfter(Instant.now().minusSeconds(1));

        afterFirstAttempt.setNextAttemptAt(Instant.now().minusSeconds(1));
        outboxEventRepository.saveAndFlush(afterFirstAttempt);

        int secondProcessed = outboxDispatcherService.dispatchPendingEvents();

        assertThat(secondProcessed).isEqualTo(1);
        OutboxEvent afterSecondAttempt = outboxEventRepository.findById(eventId).orElseThrow();
        assertThat(afterSecondAttempt.getStatus()).isEqualTo(OutboxEventStatus.SENT);
        assertThat(afterSecondAttempt.getRetryCount()).isEqualTo(1);
        assertThat(afterSecondAttempt.getSentAt()).isNotNull();
        assertThat(failingTestPublisher.getSuccessfulPublishes()).isEqualTo(1);
    }

    @Test
    void returnsStructuredErrorForInvalidBody() throws Exception {
        String invalidPayload = objectMapper.writeValueAsString(Map.of(
                "customerId", "",
                "msisdn", "invalid"
        ));

        MvcResult result = mockMvc.perform(post("/api/activations")
                        .header("Idempotency-Key", "idem-" + UUID.randomUUID())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(invalidPayload))
                .andExpect(status().isBadRequest())
                .andReturn();

        JsonNode error = objectMapper.readTree(result.getResponse().getContentAsString());
        assertThat(error.has("timestamp")).isTrue();
        assertThat(error.get("status").asInt()).isEqualTo(400);
        assertThat(error.has("error")).isTrue();
        assertThat(error.has("message")).isTrue();
        assertThat(error.has("path")).isTrue();
    }

    @Test
    void returnsStructuredErrorForMissingIdempotencyHeader() throws Exception {
        String payload = objectMapper.writeValueAsString(Map.of(
                "customerId", "customer-x",
                "msisdn", "48123123123"
        ));

        MvcResult result = mockMvc.perform(post("/api/activations")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isBadRequest())
                .andReturn();

        JsonNode error = objectMapper.readTree(result.getResponse().getContentAsString());
        assertThat(error.get("status").asInt()).isEqualTo(400);
        assertThat(error.get("message").asText()).containsIgnoringCase("Idempotency-Key");
    }

    @Test
    void marksEventAsFailedAfterMaxRetries() throws Exception {
        createActivation("idem-" + UUID.randomUUID(), "customer-dl", "48999888777", 201);
        OutboxEvent event = outboxEventRepository.findAll().getFirst();
        UUID eventId = event.getId();

        failingTestPublisher.failNextPublishes(100);

        // max-retries is 3 in test profile
        for (int i = 0; i < 3; i++) {
            OutboxEvent current = outboxEventRepository.findById(eventId).orElseThrow();
            current.setNextAttemptAt(Instant.now().minusSeconds(1));
            outboxEventRepository.saveAndFlush(current);

            outboxDispatcherService.dispatchPendingEvents();
        }

        OutboxEvent finalEvent = outboxEventRepository.findById(eventId).orElseThrow();
        assertThat(finalEvent.getStatus()).isEqualTo(OutboxEventStatus.FAILED);
        assertThat(finalEvent.getRetryCount()).isEqualTo(3);
        assertThat(finalEvent.getSentAt()).isNotNull();
    }

    private JsonNode createActivation(String idempotencyKey, String customerId, String msisdn, int expectedStatus)
            throws Exception {
        String payload = objectMapper.writeValueAsString(Map.of(
                "customerId", customerId,
                "msisdn", msisdn
        ));

        MvcResult result = mockMvc.perform(post("/api/activations")
                        .header("Idempotency-Key", idempotencyKey)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().is(expectedStatus))
                .andReturn();

        return objectMapper.readTree(result.getResponse().getContentAsString());
    }

    @TestConfiguration
    static class TestOutboxPublisherConfiguration {

        @Bean
        @Primary
        FailingTestPublisher testOutboxPublisher() {
            return new FailingTestPublisher();
        }
    }

    static class FailingTestPublisher implements OutboxPublisher {

        private final AtomicInteger failuresRemaining = new AtomicInteger(0);
        private final AtomicInteger successfulPublishes = new AtomicInteger(0);

        void failNextPublishes(int count) {
            failuresRemaining.set(count);
        }

        int getSuccessfulPublishes() {
            return successfulPublishes.get();
        }

        void reset() {
            failuresRemaining.set(0);
            successfulPublishes.set(0);
        }

        @Override
        public void publish(OutboxEvent outboxEvent) {
            if (failuresRemaining.getAndUpdate(value -> Math.max(0, value - 1)) > 0) {
                throw new IllegalStateException("Simulated publisher failure");
            }
            successfulPublishes.incrementAndGet();
        }
    }
}
