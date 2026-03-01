package com.example.outboxdemo.api;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

public record ActivationRequest(
        @NotBlank @Size(max = 64) String customerId,
        @NotBlank
        @Pattern(regexp = "^[1-9][0-9]{7,14}$", message = "msisdn must be E.164 digits without leading +")
        String msisdn
) {
}
