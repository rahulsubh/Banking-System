package com.banking.transactionservice.Enums;

/**
 * Transaction lifecycle flow:
 * PENDING -> PROCESSING -> COMPLETED (CLEAN Transaction)
 *                       -> PENDING_VERIFICATION (suspicious transaction)
 *                                      -> COMPLETED (verified)
 *                                      -> FLAGGED (SAGA REFUND)
 *                       -> FAILED
 *                       -> FLAGGED
 */

public enum TransactionStatus {
    PENDING,
    PROCESSING,
    PENDING_VERIFICATION,
    COMPLETED,
    FAILED,
    FLAGGED
}
