package io.streampulse.orderapi;

import io.streampulse.common.OrderEvent;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(OrderController.class)
class OrderControllerTest {

    private static final String VALID_ORDER = "{\"customerId\":\"cust-1\",\"region\":\"APAC\",\"category\":\"toys\",\"amount\":19.90}";

    @Autowired
    MockMvc mvc;

    @MockitoBean
    OrderPublisher publisher;

    @Test
    void validOrderIsAcceptedAndPublishedWithSystemFields() throws Exception {
        when(publisher.publish(any(OrderEvent.class))).thenReturn(CompletableFuture.completedFuture(null));

        mvc.perform(post("/api/orders").contentType(MediaType.APPLICATION_JSON).content(VALID_ORDER))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.orderId").isNotEmpty())
                .andExpect(jsonPath("$.eventId").isNotEmpty());

        ArgumentCaptor<OrderEvent> sent = ArgumentCaptor.forClass(OrderEvent.class);
        verify(publisher).publish(sent.capture());
        assertThat(sent.getValue().customerId()).isEqualTo("cust-1");
        assertThat(sent.getValue().status()).isEqualTo("CREATED");
        assertThat(sent.getValue().amount()).isEqualByComparingTo("19.90");
        assertThat(sent.getValue().createdAt()).isNotNull();
    }

    @Test
    void invalidOrderIsRejectedAndNothingIsPublished() throws Exception {
        String bad = "{\"customerId\":\" \",\"region\":\"APAC\",\"category\":\"toys\",\"amount\":0}";

        mvc.perform(post("/api/orders").contentType(MediaType.APPLICATION_JSON).content(bad))
                .andExpect(status().isBadRequest());

        verifyNoInteractions(publisher);
    }

    @Test
    void unreadableBodyIsRejectedAndNothingIsPublished() throws Exception {
        mvc.perform(post("/api/orders").contentType(MediaType.APPLICATION_JSON).content("not json"))
                .andExpect(status().isBadRequest());

        verifyNoInteractions(publisher);
    }

    @Test
    void kafkaFailureAnswers503() throws Exception {
        when(publisher.publish(any(OrderEvent.class)))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("broker down")));

        mvc.perform(post("/api/orders").contentType(MediaType.APPLICATION_JSON).content(VALID_ORDER))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.error").value("could not publish to Kafka"));
    }

    @Test
    void bulkPublishesTheRequestedNumberOfOrdersAndFlushes() throws Exception {
        mvc.perform(post("/api/orders/bulk").param("count", "3"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.published").value(3));

        verify(publisher, times(3)).publish(any(OrderEvent.class));
        verify(publisher).flush();
    }
}