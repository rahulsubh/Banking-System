package com.banking.transactionservice.Event;

import java.math.BigDecimal;

public record TransactionInitiatedEvent(
        String transactionId,
        String senderAccountNumber,
        String receiverAccountNumber,
        BigDecimal amount,
        String description
) {
}
