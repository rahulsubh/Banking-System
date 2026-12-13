package com.banking.accountservice.dto.response;

import com.banking.accountservice.enums.AccountStatus;
import com.banking.accountservice.enums.AccountType;

import java.math.BigDecimal;
import java.time.LocalDateTime;

public record AccountResponse(
        String id,
        String accountNumber,
        String accountHolderName,
        String email,
        String phone,
        AccountType accountType,
        AccountStatus accountStatus,
        BigDecimal balance,
        BigDecimal dailyTransactionLimit,
        LocalDateTime createdAt
) {
    public static AccountResponse fromEntity(com.banking.accountservice.entity.Account account) {
        return new AccountResponse(
                account.getId(),
                account.getAccountNumber(),
                account.getAccountHolderName(),
                account.getEmail(),
                account.getPhone(),
                account.getAccountType(),
                account.getAccountStatus(),
                account.getBalance(),
                account.getDailyTransactionLimit(),
                account.getCreatedAt()
        );
    }
}
