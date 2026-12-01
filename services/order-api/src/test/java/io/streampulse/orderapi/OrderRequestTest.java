package io.streampulse.orderapi;

import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

class OrderRequestTest {

    private static final Validator validator = Validation.buildDefaultValidatorFactory().getValidator();

    /** Returns the names of the fields that broke a rule. */
    private static Set<String> invalidFields(OrderRequest request) {
        Set<ConstraintViolation<OrderRequest>> violations = validator.validate(request);
        return violations.stream()
                .map(v -> v.getPropertyPath().toString())
                .collect(Collectors.toSet());
    }

    @Test
    void validRequestPasses() {
        assertThat(invalidFields(new OrderRequest("cust-1", "APAC", "toys", new BigDecimal("19.90")))).isEmpty();
    }

    @Test
    void blankCustomerIsRejected() {
        assertThat(invalidFields(new OrderRequest("   ", "APAC", "toys", BigDecimal.TEN)))
                .containsExactly("customerId");
    }

    @Test
    void missingRegionAndCategoryAreRejected() {
        assertThat(invalidFields(new OrderRequest("cust-1", null, "", BigDecimal.TEN)))
                .containsExactlyInAnyOrder("region", "category");
    }

    @Test
    void missingAmountIsRejected() {
        assertThat(invalidFields(new OrderRequest("cust-1", "APAC", "toys", null)))
                .containsExactly("amount");
    }

    @Test
    void zeroAndNegativeAmountsAreRejected() {
        assertThat(invalidFields(new OrderRequest("cust-1", "APAC", "toys", BigDecimal.ZERO)))
                .containsExactly("amount");
        assertThat(invalidFields(new OrderRequest("cust-1", "APAC", "toys", new BigDecimal("-5"))))
                .containsExactly("amount");
    }

    @Test
    void smallestAllowedAmountPasses() {
        assertThat(invalidFields(new OrderRequest("cust-1", "APAC", "toys", new BigDecimal("0.01")))).isEmpty();
    }
}