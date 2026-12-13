package com.banking.accountservice.service.KafkaConsumer;

import com.banking.accountservice.service.AccountService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.Map;

@Service
@Slf4j
@RequiredArgsConstructor
public class AccountEventConsumer {

    private final AccountService accountService;

    /**
     * Consume transaction completed event from Kafka
     * Credits receiver's account with the amount transferred
     * @param payload
     */

    @KafkaListener(topics = "transaction.completed")
    public void consumeTransactionCompleted(
            @Payload Map<String, Object> payload
            ){
        try{
            log.info("Received transaction completed event: {}", payload);
            String receiverAccountNumber = (String) payload.get("receiverAccountNumber");
            BigDecimal amount = new BigDecimal(payload.get("amount").toString());
            log.info("Crediting account number: {} with amount: {}", receiverAccountNumber, amount);
            accountService.creditBalance(receiverAccountNumber, amount);
            log.info("Account number: {} credited successfully with amount: {}", receiverAccountNumber, amount);
        }catch (Exception e){
            log.error("Error Credit Balance: {}", e.getMessage());
        }
    }

    /**
     * Consume fraud detected event from Kafka
     * Blocks the account if fraud is detected
     * @param payload
     */

    @KafkaListener(topics = "fraud.detected")
    public void consumeFraudDetected(
            @Payload Map<String, Object> payload
    ){
        try{
            log.info("Received fraud detected event: {}", payload);
            String accountNumber = (String) payload.get("accountNumber");
            log.info("Blocking account number: {} due to fraud detected", accountNumber);
            accountService.blockAccount(accountNumber);
            log.info("Account number: {} blocked successfully due to fraud detected", accountNumber);
        }catch (Exception e){
            log.error("Error while blocking account: {}",e.getMessage());
        }
    }
}
