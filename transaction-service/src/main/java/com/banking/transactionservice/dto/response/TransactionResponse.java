package com.banking.transactionservice.dto.response;

import com.banking.transactionservice.Enums.TransactionStatus;
import com.banking.transactionservice.Enums.TransactionType;
import com.banking.transactionservice.entity.Transaction;

import java.math.BigDecimal;
import java.time.LocalDateTime;


public record TransactionResponse(
        String id,
        String senderAccountNumber,
        String receiverAccountNumber,
        BigDecimal amount,
        TransactionType transactionType,
        TransactionStatus transactionStatus,
        String description,
        String failureReason,
        String referenceNumber,
        LocalDateTime createdAt,
        LocalDateTime completedAt
) {
   public static TransactionResponse fromEntity(Transaction transaction) {
        return new TransactionResponse(
                transaction.getId(),
                transaction.getSenderAccountNumber(),
                transaction.getReceiverAccountNumber(),
                transaction.getAmount(),
                transaction.getTransactionType(),
                transaction.getTransactionStatus(),
                transaction.getDescription(),
                transaction.getFailureReason(),
                transaction.getReferenceNumber(),
                transaction.getCreatedAt(),
                transaction.getCompletedAt()
        );
    }
}
