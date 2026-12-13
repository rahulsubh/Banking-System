package com.banking.accountservice.service.impl;

import com.banking.accountservice.Repository.AccountRepository;
import com.banking.accountservice.dto.request.CreateAccountRequest;
import com.banking.accountservice.dto.response.AccountResponse;
import com.banking.accountservice.entity.Account;
import com.banking.accountservice.enums.AccountStatus;
import com.banking.accountservice.enums.AccountType;
import com.banking.accountservice.service.AccountService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.security.SecureRandom;

@Service
@Slf4j
@RequiredArgsConstructor
public class AccountServiceImpl implements AccountService {

    private final AccountRepository accountRepository;
    private static SecureRandom random = new SecureRandom();

    /**
     * Create a new account
     * @param request
     * @return account response
     */

    @Override
    public AccountResponse createAccount(CreateAccountRequest request) {
        log.info("Creating account for request: {}", request.getEmail());
        if(accountRepository.existsByEmail(request.getEmail())) {
            throw new RuntimeException("Account with email " + request.getEmail() + " already exists");
        }
        Account account = Account.builder()
                .accountNumber(generateAccountNumber())
                .accountHolderName(request.getAccountHolderName())
                .email(request.getEmail())
                .phone(request.getPhone())
                .accountType(request.getAccountType())
                .accountStatus(AccountStatus.ACTIVE)
                .balance(request.getInitialDeposit())
                .dailyTransactionLimit(
                        request.getAccountType() == AccountType.SAVINGS ?
                                BigDecimal.valueOf(100000) :
                                BigDecimal.valueOf(500000)
                )
                .build();
        Account savedAccount = accountRepository.save(account);
        log.info("Account created successfully for email: {}", request.getEmail());
        return AccountResponse.fromEntity(savedAccount);
    }

    /**
     * Get account by account number
     * @param accountNumber
     * @return account
     */

    @Override
    public AccountResponse getAccount(String accountNumber) {
        log.info("Fetching account for account number: {}", accountNumber);
        Account account = accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new RuntimeException("Account with account number " + accountNumber + " not found"));
        log.info("Account fetched successfully for account number: {}", accountNumber);
        return AccountResponse.fromEntity(account);
    }

    /**
     * Get balance for account number
     * @param accountNumber
     * @return balance
     */

    @Override
    public BigDecimal getBalance(String accountNumber) {
        log.info("Fetching balance for account number: {}", accountNumber);
        Account account = accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new RuntimeException("Account with account number " + accountNumber + " not found"));
        log.info("Balance for account number {} is {}", accountNumber, account.getBalance());
        return account.getBalance();
    }

    /**
     * Block Account - called by Fraud detection Service via Kafka
     * @param accountNumber
     */

    @Override
    public void blockAccount(String accountNumber) {
        log.info("Blocking account with account number: {}", accountNumber);
        Account account = accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new RuntimeException("Account with account number " + accountNumber + " not found"));
        account.setAccountStatus(AccountStatus.BLOCKED);
        accountRepository.save(account);
        log.info("Account with account number: {} blocked successfully", accountNumber);
    }

    /**
     * Deduct balance for account number
     * @param accountNumber
     * @param amount
     */

    @Override
    public void deductBalance(String accountNumber, BigDecimal amount) {
        log.info("Deducting balance for account number: {}", accountNumber);
        Account account = accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new RuntimeException("Account with account number " + accountNumber + " not found"));
        if(account.getAccountStatus() != AccountStatus.ACTIVE){
            throw new RuntimeException("Account with account number " + accountNumber + " is not active");
        }
        if (account.getBalance().compareTo(amount) < 0){
            throw new RuntimeException("Insufficient balance in account number " + accountNumber);
        }
        account.setBalance(account.getBalance().subtract(amount));
        accountRepository.save(account);
        log.info("Balance deducted successfully for account number: {}. New balance: {}", accountNumber, account.getBalance());
    }

    /**
     * Credit balance for account number
     * Called by Transaction service via Kafka
     * @param accountNumber
     * @param amount
     */

    @Override
    public void creditBalance(String accountNumber, BigDecimal amount) {
        log.info("Crediting balance for account number: {}", accountNumber);
        Account account = accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new RuntimeException("Account with account number " + accountNumber + " not found"));
        if(account.getAccountStatus() != AccountStatus.ACTIVE){
            throw new RuntimeException("Account with account number " + accountNumber + " is not active");
        }
        account.setBalance(account.getBalance().add(amount));
        accountRepository.save(account);
        log.info("Balance credited successfully for account number: {}. New balance: {}", accountNumber, account.getBalance());
    }


    //Generate a unique 12-digit account number
    private String generateAccountNumber() {
       String accountNumber;
       do{
           long number = random.nextLong(1_000_000_000L);
           accountNumber = String.format("%012d", number);
       }while (accountRepository.existsByAccountNumber(accountNumber));
       return accountNumber;
    }
}
