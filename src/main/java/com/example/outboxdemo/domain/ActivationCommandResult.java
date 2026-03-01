package com.example.outboxdemo.domain;

public record ActivationCommandResult(ActivationOrder activationOrder, boolean created) {
}
