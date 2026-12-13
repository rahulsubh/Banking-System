package com.banking.paymentservice.service;

import com.banking.paymentservice.dto.request.CreatePaymentRequest;
import com.banking.paymentservice.dto.response.PaymentOrderResponse;
import com.razorpay.RazorpayException;

import java.util.Map;

public interface PaymentService {
    PaymentOrderResponse createPaymentOrder(CreatePaymentRequest request) throws RazorpayException;
    void handleWebhook(Map<String, Object> payload);
}
