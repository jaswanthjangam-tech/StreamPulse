package io.streampulse.orderapi;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.streampulse.common.OrderEvent;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

/**
 * Serializes events and sends them to Kafka, keyed by customer so a customer's
 * events stay ordered.
 */
@Service
public class OrderPublisher {

    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper mapper;
    private final String topic;
    private final Counter published;
    private final Counter failed;

    public OrderPublisher(KafkaTemplate<String, String> kafka,
            ObjectMapper mapper,
            MeterRegistry registry,
            @Value("${streampulse.topic:orders.v1}") String topic) {
        this.kafka = kafka;
        this.mapper = mapper;
        this.topic = topic;
        this.published = Counter.builder("streampulse.orders.published").tag("result", "ok").register(registry);
        this.failed = Counter.builder("streampulse.orders.published").tag("result", "failed").register(registry);
    }

    public CompletableFuture<SendResult<String, String>> publish(OrderEvent event) {
        String json;
        try {
            json = mapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("cannot serialize order event", e);
        }
        return kafka.send(topic, event.customerId(), json).whenComplete((result, error) -> {
            if (error == null) {
                published.increment();
            } else {
                failed.increment();
            }
        });
    }

    public void flush() {
        kafka.flush();
    }
}