package com.banking.frauddetectionservice.model;

public record FraudCheckResult(
       boolean isFraud,
        String reason
) {
}
