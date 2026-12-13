package com.banking.transactionservice.Service.KafkaConsumer;

import com.banking.transactionservice.Constants.TransactionConstants;
import com.banking.transactionservice.Enums.TransactionStatus;
import com.banking.transactionservice.Repository.TransactionRepository;
import com.banking.transactionservice.Service.TransactionService;
import com.banking.transactionservice.entity.Transaction;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

@Service
@Slf4j
@RequiredArgsConstructor
public class TransactionEventConsumer {

    private final TransactionRepository transactionRepository;
    private final TransactionService transactionService;
    private final RedisTemplate<String, String> redisTemplate;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    /**
     * Consumes verification.required topic
     * Generates OTP and ask user to verify
     * @param payload
     */

    @KafkaListener(topics = "verification.required")
    public void consumeVerificationRequired(
            @Payload Map<String, Object> payload
            ){
        try{
            String transactionId = (String) payload.get("transactionId");
            String accountNumber = (String) payload.get("accountNumber");
            String reason = (String) payload.get("reason");

            log.info("Verification required - transaction: {} reason: {}",
                    transactionId, reason);
            Transaction transaction = transactionRepository.findById(transactionId)
                    .orElseThrow(() -> new RuntimeException("Transaction not found " + transactionId));

            if(transaction.getTransactionStatus() != TransactionStatus.PROCESSING){
                log.warn("Transaction {} not PROCESSING - Skipping", transactionId);
                return;
            }

            //Generate 6 digit OTP
            String otp = String.format("%06d", (int) (Math.random() * 900000) + 100000);

            //Store OTP in Redis - expires in 5 minutes
            String otpKey = "verification:otp" + transactionId;
            redisTemplate.opsForValue()
                    .set(otpKey, otp, Duration.ofMinutes(TransactionConstants.OTP_EXPIRY_MINUTES));

            //Update Status
            transaction.setTransactionStatus(TransactionStatus.PENDING_VERIFICATION);
            transactionRepository.save(transaction);

            log.info("OTP generated for transaction: {} expires in {} min",
                    transactionId, TransactionConstants.OTP_EXPIRY_MINUTES);

            //Notify User
            Map<String, Object> otpEvent = new HashMap<>();
            otpEvent.put("transactionId", transactionId);
            otpEvent.put("accountNumber", accountNumber);
            otpEvent.put("reason", reason);
            otpEvent.put("otp", otp);
            otpEvent.put("amount", payload.get("amount"));
            kafkaTemplate.send(
                    TransactionConstants.TRANSACTION_OTP_GENERATED_TOPIC,
                    transactionId,
                    otpEvent
            );

        } catch (Exception e) {
            log.error("Error handling verification required: {}", e.getMessage());
        }
    }

    @KafkaListener(topics = "fraud.check.clean")
    public void consumeFraudCheckCleanResult(
            @Payload Map<String, Object> payload
    ){
        try{
            String transactionId = (String) payload.get("transactionId");
            transactionService.processFraudCheckCleanResult(transactionId);

        } catch (Exception e) {
            log.error("Error processing fraud check result: {}", e.getMessage());
        }
    }
}
