package io.streampulse.orderapi;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.math.BigDecimal;

public record OrderRequest(
        @NotBlank String customerId,
        @NotBlank String region,
        @NotBlank String category,
        @NotNull @DecimalMin("0.01") BigDecimal amount) {
}