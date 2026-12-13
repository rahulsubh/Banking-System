package com.banking.frauddetectionservice.service.impl;

import com.banking.frauddetectionservice.client.AccountServiceClient;
import com.banking.frauddetectionservice.constants.FraudConstants;
import com.banking.frauddetectionservice.model.FraudCheckResult;
import com.banking.frauddetectionservice.service.FraudDetectionService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

@Service
@Slf4j
@RequiredArgsConstructor
public class FraudDetectionServiceImpl implements FraudDetectionService {

    private final AccountServiceClient accountServiceClient;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final RedisTemplate<String, String> redisTemplate;

    @Value("${fraud.max-transactions-per-minute}")
    private int maxTransactionsPerMinute;

    @Value("${fraud.suspicious-amount-multiplier}")
    private double suspiciousAmountMultiplier;

    @Value("${fraud.max-balance-percentage}")
    private double maxBalancePercentage;

    /**
     * Checking the transaction weather it's a fraud or clean
     * @param payload
     */

    @Override
    public void checkTransaction(Map<String, Object> payload) {
        String transactionId = (String) payload.get("transactionId");
        String accountNumber = (String) payload.get("senderAccountNumber");
        BigDecimal amount = new BigDecimal(payload.get("amount").toString());

        //Fetch Real Balance from Account Service

        BigDecimal senderBalance = accountServiceClient.getBalance(accountNumber);

        log.info("Checking Transaction: {} account: {} amount: {} balance: {}",
                transactionId,
                accountNumber,
                amount,
                senderBalance);

        FraudCheckResult result = performFraudChecks(accountNumber, amount, senderBalance);

        if(result.isFraud()){
            log.info("Suspicious activity detected - account: {} "+
                    "reason: {} - requesting OTP verification", accountNumber, result.reason());
            log.info("Publishing verification required event for transaction: {}", transactionId);
            Map<String, Object> verificationEvent = new HashMap<>();
            verificationEvent.put("transactionId", transactionId);
            verificationEvent.put("accountNumber", accountNumber);
            verificationEvent.put("amount", amount);
            verificationEvent.put("reason", result.reason());

            kafkaTemplate.send(
                    FraudConstants.VERIFICATION_REQUIRED_TOPIC,
                    transactionId,
                    verificationEvent
            );
            log.info("Published Verification Event for transaction: {}", transactionId);
        }else{
            //Transaction is clean
            log.info("Transaction clean Event Published for transaction: {}", transactionId);
            Map<String, Object> transactionCleanEvent = new HashMap<>();
            transactionCleanEvent.put("transactionId", transactionId);
            transactionCleanEvent.put("isFraud", false);
            transactionCleanEvent.put("reason", null);

            kafkaTemplate.send(
                    FraudConstants.FRAUD_CHECK_CLEAN_RESULT_TOPIC,
                    transactionId,
                    transactionCleanEvent
            );
        }

    }

    private FraudCheckResult performFraudChecks(
            String accountNumber,
            BigDecimal amount,
            BigDecimal senderBalance
    ){
        //Pattern 1: Velocity check
        if(isVelocityExceeded(accountNumber)){
            return new FraudCheckResult(
                    true,
                    "Too many transactions in 60 seconds "+
                            "- Velocity limit exceeded"
            );
        }

        // Pattern 2: Amount Check
        if(isAmountSuspicious(accountNumber, amount)){
            return new FraudCheckResult(
                    true,
                    "Unusual transaction amount "+
                            "- exceeds 3x your average"
            );
        }

        //Pattern 3: Balance check
        if(senderBalance.compareTo(BigDecimal.ZERO) > 0
                && isBalanceCheckFailed(senderBalance, amount)){
            return new FraudCheckResult(
                    true,
                    "Transaction exceed 90% of account balance"
            );
        }

        return new FraudCheckResult(false, null);
    }

    private boolean isVelocityExceeded(String accountNumber){
        String key = "fraud:velocity" + accountNumber;
        Long count = redisTemplate.opsForValue().increment(key);

        if(count != null && count == 1){
            redisTemplate.expire(key, Duration.ofSeconds(60));
        }

        log.info("Velocity Check - account: {} count: {}/{}",
                accountNumber,
                count,
                maxTransactionsPerMinute);
        return  count != null && count > maxTransactionsPerMinute;
    }

    boolean isAmountSuspicious(String accountNumber, BigDecimal amount){
        String avgKey = "fraud:avg_amount:v2:" + accountNumber;
        String countKey = "fraud:avg_count:v2:" + accountNumber;
        String avgStr = redisTemplate.opsForValue().get(avgKey);

        if(avgStr == null){
            redisTemplate.opsForValue().set(avgKey, amount.toString());
            redisTemplate.opsForValue().set(countKey, "1");
            return false;
        }

        BigDecimal avgAmount = new BigDecimal(avgStr);
        String countStr = redisTemplate.opsForValue().get(countKey);
        long previousCount = countStr == null ? 1 : Long.parseLong(countStr);
        BigDecimal threshold = avgAmount.multiply(
                BigDecimal.valueOf(suspiciousAmountMultiplier)
        );

        boolean suspicious = amount.compareTo(threshold) > 0;
        log.info("Amount check - amount: {} threshold: {} suspicious: {}",
                amount, threshold, suspicious);

        if (!suspicious) {
            long updatedCount = Math.addExact(previousCount, 1);
            BigDecimal newAvg = avgAmount
                    .multiply(BigDecimal.valueOf(previousCount))
                    .add(amount)
                    .divide(BigDecimal.valueOf(updatedCount), 2, RoundingMode.HALF_UP);
            redisTemplate.opsForValue().set(avgKey, newAvg.toString());
            redisTemplate.opsForValue().set(countKey, Long.toString(updatedCount));
        }

        return suspicious;
    }

    private boolean isBalanceCheckFailed(BigDecimal senderBalance, BigDecimal amount){
        BigDecimal maxAllowed = senderBalance.multiply(
                BigDecimal.valueOf(maxBalancePercentage)
        );
        log.info("Balance check - amount: {} maxAllowed: {} suspicious: {}",
                amount, maxAllowed, amount.compareTo(maxAllowed) > 0);
        return amount.compareTo(maxAllowed) > 0;
    }
}
