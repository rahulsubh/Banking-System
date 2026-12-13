package com.banking.paymentservice.dto.request;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class CreatePaymentRequest {

    @NotBlank(message = "Account Number is Required")
    private String accountNumber;

    @NotNull(message = "Amount is required")
    @Positive(message = "Amount should be greater than zero ")
    private BigDecimal amount;

    private String description;
}
