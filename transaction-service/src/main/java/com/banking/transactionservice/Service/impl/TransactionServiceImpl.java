package com.banking.transactionservice.Service.impl;

import com.banking.transactionservice.Client.AccountServiceClient;
import com.banking.transactionservice.Constants.TransactionConstants;
import com.banking.transactionservice.Enums.TransactionStatus;
import com.banking.transactionservice.Enums.TransactionType;
import com.banking.transactionservice.Event.TransactionCompletedEvent;
import com.banking.transactionservice.Event.TransactionInitiatedEvent;
import com.banking.transactionservice.Repository.TransactionRepository;
import com.banking.transactionservice.Service.TransactionService;
import com.banking.transactionservice.dto.request.TransferRequest;
import com.banking.transactionservice.dto.response.TransactionResponse;
import com.banking.transactionservice.entity.Transaction;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Service
@Slf4j
@RequiredArgsConstructor
public class TransactionServiceImpl implements TransactionService {

    private final TransactionRepository transactionRepository;
    private final AccountServiceClient accountServiceClient;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final RedisTemplate<String, String> redisTemplate;

    /**
     * SAGA STEP 1: Initiate transfer
     * Deducts from sender via feign call to account-service
     * Saves transaction as PROCESSING
     * Publishes event to kafka topic transaction.initiated for fraud check
     * Returns
     * @param request
     * @return
     */

    @Override
    public TransactionResponse transfer(TransferRequest request) {
        log.info("SAGA START - Transfer: {} -> {} Amount: {}",
                request.getSenderAccountNumber(),
                request.getReceiverAccountNumber(),
                request.getAmount());
        //SAGA STEP 1: deduct from sender account via feign call to account-service
        accountServiceClient.deductBalance(
                request.getSenderAccountNumber(),
                request.getAmount()
        );
        Transaction transaction = Transaction.builder()
                .senderAccountNumber(request.getSenderAccountNumber())
                .receiverAccountNumber(request.getReceiverAccountNumber())
                .amount(request.getAmount())
                .transactionType(TransactionType.TRANSFER)
                .transactionStatus(TransactionStatus.PROCESSING)
                .description(request.getDescription())
                .referenceNumber(UUID.randomUUID().toString())
                .build();
        Transaction savedTransaction = transactionRepository.save(transaction);
        log.info("Transaction saved with ID: {} and status: {}",
                savedTransaction.getId(),
                savedTransaction.getTransactionStatus());

        //SAGA STEP 2: Publish event to kafka topic transaction.initiated for fraud check
        log.info("Publishing TransactionInitiatedEvent to Kafka for transactionId: {}",
                savedTransaction.getId());

        TransactionInitiatedEvent event = new TransactionInitiatedEvent(
                savedTransaction.getId(),
                savedTransaction.getSenderAccountNumber(),
                savedTransaction.getReceiverAccountNumber(),
                savedTransaction.getAmount(),
                savedTransaction.getDescription()
        );
        kafkaTemplate.send(
                TransactionConstants.TRANSACTION_INITIATED_TOPIC,
                savedTransaction.getId(),
                event
        );
        log.info("SAGA STEP 2 COMPLETE - TransactionInitiatedEvent published to Kafka for transactionId: {}",
                savedTransaction.getId());

        return TransactionResponse.fromEntity(savedTransaction);
    }

    @Override
    public TransactionResponse getTransaction(String transactionId) {
        Transaction transaction = transactionRepository.findById(transactionId)
                .orElseThrow(() -> new RuntimeException("Transaction not found with ID: " + transactionId));
        return TransactionResponse.fromEntity(transaction);
    }

    @Override
    public List<TransactionResponse> getTransactionHistory(String accountNumber) {
        return transactionRepository.findBySenderAccountNumberOrderByCreatedAtDesc(accountNumber)
                .stream()
                .map(TransactionResponse::fromEntity)
                .toList();
    }

    @Override
    public TransactionResponse verifyOtp(String transactionId, String otp) {
        log.info("OTP verification for the transaction: {}", transactionId);

        Transaction transaction = transactionRepository.findById(transactionId)
                .orElseThrow(() -> new RuntimeException("Transaction not found " + transactionId));
        String otpKey = "verification:otp" + transactionId;
        String storedOtp = redisTemplate.opsForValue().get(otpKey);

        if(storedOtp == null){
            //OTP EXPIRED
            log.warn("OTP expired for transaction: {}", transactionId);
            compensateTransaction(transaction, "OTP expired - transaction cancelled and amount refunded");
            return TransactionResponse.fromEntity(transaction);
        }

        if(!storedOtp.equals(otp)){
            //BLOCK Account and refund
            log.warn("Wrong OTP - blocking account and refunding: {}", transactionId);
            redisTemplate.delete(otpKey);
            blockAccountAndCompensate(transaction,
                    "Wrong OTP entered - transaction cancelled. "+
                    "account blocked for security");
            return TransactionResponse.fromEntity(transaction);
        }

        //OTP correct - complete transaction
        log.info("OTP verified - completing transaction: {}", transactionId);
        redisTemplate.delete(otpKey);
        completeTransaction(transaction);
        return TransactionResponse.fromEntity(transaction);
    }

    @Override
    public void processFraudCheckCleanResult(String transactionId) {
        Transaction transaction = transactionRepository.findById(transactionId)
                .orElseThrow(() -> new RuntimeException("Transaction not found " + transactionId));

        if(transaction.getTransactionStatus() != TransactionStatus.PROCESSING){
            log.warn("Transaction {} not PROCESSING - Skipping", transactionId);
            return;
        }

        completeTransaction(transaction);
    }

    private void compensateTransaction(Transaction transaction, String reason){

        log.warn("SAGA Compensation - refunding: {} amount: {}",
                transaction.getSenderAccountNumber(),
                transaction.getAmount());

        accountServiceClient.creditBalance(
                transaction.getSenderAccountNumber(),
                transaction.getAmount());
        transaction.setTransactionStatus(TransactionStatus.FLAGGED);
        transaction.setFailureReason(reason +
                "SAGA Compensation executed, amount refunded at " + LocalDateTime.now());
        transactionRepository.save(transaction);

        //Publish Refund Event - Notification Service will alert user
        Map<String, Object> refundEvent = new HashMap<>();
        refundEvent.put("transactionId", transaction.getId());
        refundEvent.put("senderAccountNumber", transaction.getSenderAccountNumber());
        refundEvent.put("amount", transaction.getAmount());
        refundEvent.put("reason", reason);

        kafkaTemplate.send(
                TransactionConstants.TRANSACTION_REFUNDED_TOPIC,
                transaction.getId(),
                refundEvent
        );
        log.info("SAGA COMPENSATION COMPLETE - {} refunded to {}",
                transaction.getAmount(),
                transaction.getSenderAccountNumber());

    }

    private void blockAccountAndCompensate(Transaction transaction, String reason){
        //Publish Fraud.detected event and Account service will block account.
        Map<String, Object> fraudEvent = new HashMap<>();
        fraudEvent.put("transactionId", transaction.getId());
        fraudEvent.put("accountNumber", transaction.getSenderAccountNumber());
        fraudEvent.put("reason", reason);

        kafkaTemplate.send(
                TransactionConstants.FRAUD_DETECTED_TOPIC,
                transaction.getId(),
                fraudEvent
        );
        log.warn("fraud.detected published - account: {} will be blocked, Kindly contact to your bank",
                transaction.getSenderAccountNumber());

        //SAGA COMPENSATION - refund sender
        compensateTransaction(transaction, reason);
    }

    private void completeTransaction(Transaction transaction){
        transaction.setTransactionStatus(TransactionStatus.COMPLETED);
        transaction.setCompletedAt(LocalDateTime.now());
        transactionRepository.save(transaction);

        // Publish the transaction.completed event
        TransactionCompletedEvent transactionCompletedEvent =
                new TransactionCompletedEvent(
                        transaction.getId(),
                        transaction.getSenderAccountNumber(),
                        transaction.getReceiverAccountNumber(),
                        transaction.getAmount(),
                        transaction.getDescription()
                );

        kafkaTemplate.send(
                TransactionConstants.TRANSACTION_COMPLETED_TOPIC,
                transaction.getId(),
                transactionCompletedEvent
        );

        log.info("SAGA COMPLETE - Transaction {} completed",
                transaction.getId());
    }
}
