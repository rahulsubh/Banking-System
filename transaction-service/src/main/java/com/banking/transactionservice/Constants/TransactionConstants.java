package com.banking.transactionservice.Constants;

public class TransactionConstants {

    public static final String TRANSACTION_INITIATED_TOPIC = "transaction.initiated";
    public static final String TRANSACTION_COMPLETED_TOPIC = "transaction.completed";
    public static final String TRANSACTION_REFUNDED_TOPIC = "transaction.refunded";
    public static final long OTP_EXPIRY_MINUTES = 5;
    public static final String TRANSACTION_OTP_GENERATED_TOPIC = "transaction.otp.generated";
    public static final String FRAUD_DETECTED_TOPIC = "fraud.detected";

}
