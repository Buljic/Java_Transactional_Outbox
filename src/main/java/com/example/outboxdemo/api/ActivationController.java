package com.example.outboxdemo.api;

import com.example.outboxdemo.domain.ActivationCommandResult;
import com.example.outboxdemo.domain.ActivationOrderService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@Validated
@RequestMapping("/api/activations")
public class ActivationController {

    private final ActivationOrderService activationOrderService;

    public ActivationController(ActivationOrderService activationOrderService) {
        this.activationOrderService = activationOrderService;
    }

    @PostMapping
    public ResponseEntity<ActivationResponse> createActivation(
            @RequestHeader("Idempotency-Key") @NotBlank String idempotencyKey,
            @Valid @RequestBody ActivationRequest request
    ) {
        ActivationCommandResult result = activationOrderService.createActivationOrder(
                idempotencyKey,
                request.customerId(),
                request.msisdn()
        );
        HttpStatus status = result.created() ? HttpStatus.CREATED : HttpStatus.OK;
        return ResponseEntity.status(status).body(ActivationResponse.from(result.activationOrder()));
    }
}
