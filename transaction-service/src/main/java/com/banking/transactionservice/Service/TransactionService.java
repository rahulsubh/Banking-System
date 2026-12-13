package com.banking.transactionservice.Service;

import com.banking.transactionservice.dto.request.TransferRequest;
import com.banking.transactionservice.dto.response.TransactionResponse;

import java.util.List;

public interface TransactionService {
    TransactionResponse transfer(TransferRequest request);
    TransactionResponse getTransaction(String transactionId);
    List<TransactionResponse> getTransactionHistory(String accountNumber);
    TransactionResponse verifyOtp(String transactionId, String otp);
    void processFraudCheckCleanResult(String transactionId);
}
