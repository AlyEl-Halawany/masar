package io.masar.order.ops;

import io.masar.order.api.dto.CreateOrderRequest;
import io.masar.order.api.dto.OrderLineRequest;
import io.masar.order.api.dto.OrderResponse;
import io.masar.order.outbox.OutboxPublisher;
import io.masar.order.service.OrderService;
import io.masar.order.support.AbstractIntegrationTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.web.client.RestClientException;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.redirectedUrl;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@AutoConfigureMockMvc
class OpsPageIntegrationTest extends AbstractIntegrationTest {

    @MockitoBean
    private FulfilmentClient fulfilmentClient;

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private OrderService orderService;

    @Autowired
    private OutboxPublisher outboxPublisher;

    @Test
    void showsOrdersWithHowTheyChangedAndTheWaitingBacklog() throws Exception {
        OrderResponse placed = orderService.placeOrder(new CreateOrderRequest(UUID.randomUUID(),
                List.of(new OrderLineRequest("SKU-KEYBOARD", 2, new BigDecimal("49.90")))));
        outboxPublisher.publishPendingEvents();
        OrderResponse waiting = orderService.placeOrder(new CreateOrderRequest(UUID.randomUUID(),
                List.of(new OrderLineRequest("SKU-DOCK", 1, new BigDecimal("129.00")))));

        when(fulfilmentClient.baseUrl()).thenReturn("http://fulfilment.test:8081");
        when(fulfilmentClient.deadLetters(anyInt())).thenReturn(List.of(
                new FulfilmentClient.DeadLetterView(1L, "orders.placed", 2, 77L, waiting.id().toString(),
                        "{\"sku\":\"SKU-MONITOR\"}",
                        "io.masar.fulfilment.service.InsufficientStockException: not enough stock",
                        Instant.parse("2027-01-02T09:00:00Z"), null)));

        mockMvc.perform(get("/ops"))
                .andExpect(status().isOk())
                .andExpect(content().string(org.hamcrest.Matchers.containsString("Masar operations")))
                .andExpect(content().string(org.hamcrest.Matchers.containsString(
                        placed.id().toString().substring(0, 8))))
                .andExpect(content().string(org.hamcrest.Matchers.containsString("PLACED")))
                .andExpect(content().string(org.hamcrest.Matchers.containsString("PENDING -&gt; PLACED")))
                .andExpect(content().string(org.hamcrest.Matchers.containsString("waiting for the broker for")))
                .andExpect(content().string(org.hamcrest.Matchers.containsString("InsufficientStockException")))
                .andExpect(content().string(org.hamcrest.Matchers.containsString("Replay")))
                .andExpect(content().string(org.hamcrest.Matchers.containsString("waiting to be published")));
    }

    @Test
    void saysSoWhenTheFulfilmentServiceCannotBeRead() throws Exception {
        when(fulfilmentClient.baseUrl()).thenReturn("http://fulfilment.test:8081");
        when(fulfilmentClient.deadLetters(anyInt())).thenThrow(new RestClientException("connection refused"));

        mockMvc.perform(get("/ops"))
                .andExpect(status().isOk())
                .andExpect(content().string(org.hamcrest.Matchers.containsString(
                        "Dead letters are not visible right now")))
                .andExpect(content().string(org.hamcrest.Matchers.containsString(
                        "the fulfilment service did not answer")));
    }

    @Test
    void replaysADeadLetterAndReturnsToThePage() throws Exception {
        mockMvc.perform(post("/ops/dead-letters/{id}/replay", 7L))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/ops"));

        verify(fulfilmentClient).replay(7L);
    }

    @Test
    void reportsAFailedReplayInsteadOfPretendingItWorked() throws Exception {
        doThrow(new RestClientException("connection refused")).when(fulfilmentClient).replay(eq(9L));

        MvcResult result = mockMvc.perform(post("/ops/dead-letters/{id}/replay", 9L))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/ops"))
                .andReturn();

        Map<String, Object> flash = result.getFlashMap();
        assertThat(flash).containsKey("error");
        assertThat(String.valueOf(flash.get("error"))).contains("could not be replayed");
    }
}
