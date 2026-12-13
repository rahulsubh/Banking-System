package com.banking.paymentservice.dto.response;

import com.banking.paymentservice.entity.Payment;

import java.math.BigDecimal;

public record PaymentOrderResponse(
        String id,
        String razorPayOrderId,
        BigDecimal amount,
        String currency,
        String paymentStatus,
        String razorpayKeyId
) {
    public static PaymentOrderResponse fromEntity(Payment payment){
        return new PaymentOrderResponse(
               payment.getId(),
               payment.getRazorPayOrderId(),
               payment.getAmount(),
               payment.getCurrency(),
               payment.getPaymentStatus().toString(),
               payment.getRazorpayPaymentId()
        );
    }
}
