package io.streampulse.orderapi;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.streampulse.common.OrderEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OrderPublisherTest {

    @Mock
    KafkaTemplate<String, String> kafka;

    private final ObjectMapper mapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();

    private OrderPublisher publisher;

    @BeforeEach
    void setUp() {
        publisher = new OrderPublisher(kafka, mapper, registry, "orders.v1");
    }

    private static OrderEvent sample() {
        return new OrderEvent("e-1", "o-1", "cust-42", "APAC", "toys",
                new BigDecimal("19.90"), "PAID", Instant.parse("2026-11-07T21:00:00Z"));
    }

    private double count(String result) {
        return registry.counter("streampulse.orders.published", "result", result).count();
    }

    @Test
    void sendsJsonToTheOrdersTopicKeyedByCustomer() throws Exception {
        when(kafka.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(null));

        publisher.publish(sample());

        ArgumentCaptor<String> topic = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> key = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> value = ArgumentCaptor.forClass(String.class);
        verify(kafka).send(topic.capture(), key.capture(), value.capture());

        assertThat(topic.getValue()).isEqualTo("orders.v1");
        assertThat(key.getValue()).isEqualTo("cust-42");

        JsonNode json = mapper.readTree(value.getValue());
        assertThat(json.get("orderId").asText()).isEqualTo("o-1");
        assertThat(json.get("createdAt").asText()).isEqualTo("2026-11-07T21:00:00Z");
    }

    @Test
    void successfulSendCountsAsOk() {
        when(kafka.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(null));

        publisher.publish(sample());

        assertThat(count("ok")).isEqualTo(1.0);
        assertThat(count("failed")).isZero();
    }

    @Test
    void failedSendCountsAsFailed() {
        when(kafka.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("broker down")));

        publisher.publish(sample());

        assertThat(count("failed")).isEqualTo(1.0);
        assertThat(count("ok")).isZero();
    }

    @Test
    void flushIsPassedToKafka() {
        publisher.flush();

        verify(kafka).flush();
    }
}