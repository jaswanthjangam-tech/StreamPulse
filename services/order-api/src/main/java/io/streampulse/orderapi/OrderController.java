package io.streampulse.orderapi;

import io.streampulse.common.OrderEvent;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@RestController
@RequestMapping("/api/orders")
@Validated
public class OrderController {

    private static final List<String> REGIONS = List.of("NA-CENTRAL", "NA-EAST", "NA-WEST", "EU-WEST", "APAC", "LATAM");
    private static final List<String> CATEGORIES = List.of("grocery", "electronics", "fashion", "home", "pharmacy",
            "toys");
    private static final List<String> STATUSES = List.of("CREATED", "CREATED", "PAID", "PAID", "SHIPPED", "CANCELLED");

    private final OrderPublisher publisher;

    public OrderController(OrderPublisher publisher) {
        this.publisher = publisher;
    }

    /**
     * Durable path: waits for the broker ack (acks=all, idempotent producer) before
     * answering 202.
     */
    @PostMapping
    public ResponseEntity<Map<String, String>> create(@Valid @RequestBody OrderRequest request) throws Exception {
        OrderEvent event = newEvent(request.customerId(), request.region(), request.category(), request.amount(),
                "CREATED");
        publisher.publish(event).get(5, TimeUnit.SECONDS);
        return ResponseEntity.accepted().body(Map.of("orderId", event.orderId(), "eventId", event.eventId()));
    }

    /**
     * Load generator: pushes N random orders. Use it to drive HPA, KEDA and the
     * dashboards.
     */
    @PostMapping("/bulk")
    public Map<String, Object> bulk(@RequestParam(defaultValue = "1000") @Min(1) @Max(100000) int count) {
        long start = System.nanoTime();
        ThreadLocalRandom random = ThreadLocalRandom.current();
        for (int i = 0; i < count; i++) {
            BigDecimal amount = BigDecimal.valueOf(5 + random.nextDouble() * 495).setScale(2, RoundingMode.HALF_UP);
            publisher.publish(newEvent("cust-" + random.nextInt(5000),
                    pick(REGIONS, random), pick(CATEGORIES, random), amount, pick(STATUSES, random)));
        }
        publisher.flush();
        return Map.of("published", count, "durationMs", (System.nanoTime() - start) / 1_000_000);
    }

    @ExceptionHandler({ ExecutionException.class, TimeoutException.class })
    @ResponseStatus(HttpStatus.SERVICE_UNAVAILABLE)
    public Map<String, String> brokerUnavailable(Exception e) {
        return Map.of("error", "could not publish to Kafka");
    }

    private static OrderEvent newEvent(String customerId, String region, String category, BigDecimal amount,
            String status) {
        return new OrderEvent(UUID.randomUUID().toString(), UUID.randomUUID().toString(),
                customerId, region, category, amount, status, Instant.now());
    }

    private static String pick(List<String> values, ThreadLocalRandom random) {
        return values.get(random.nextInt(values.size()));
    }
}