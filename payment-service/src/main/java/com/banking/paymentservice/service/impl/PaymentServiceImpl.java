package com.banking.paymentservice.service.impl;

import com.banking.paymentservice.Constants.PaymentConstant;
import com.banking.paymentservice.Enums.PaymentStatus;
import com.banking.paymentservice.dto.request.CreatePaymentRequest;
import com.banking.paymentservice.dto.response.PaymentOrderResponse;
import com.banking.paymentservice.entity.Payment;
import com.banking.paymentservice.repository.PaymentRepository;
import com.banking.paymentservice.service.PaymentService;
import com.razorpay.Order;
import com.razorpay.RazorpayClient;
import com.razorpay.RazorpayException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.json.JSONObject;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

@Service
@Slf4j
@RequiredArgsConstructor
public class PaymentServiceImpl implements PaymentService
{
    private final PaymentRepository paymentRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${razorpay.key-id}")
    private String keyId;

    @Value("${razorpay.key-secret}")
    private String keySecret;


    /**
     * Create RazorPay payment order
     * FLOW:
     * 1. Create order in razorpay
     * 2. Save payment record in db
     * 3. Return Order details to frontend
     * 4. Frontend shows RazorPay checkout page
     * 5. user pays
     * 6. RazorPay calls webhook
     * @param request
     * @return
     */

    @Override
    public PaymentOrderResponse createPaymentOrder(CreatePaymentRequest request) throws RazorpayException {
        log.info("Creating payment order for account: {} amount: {}",
                request.getAccountNumber(), request.getAmount());

        RazorpayClient razorpayClient =
                new RazorpayClient(keyId, keySecret);

        int convertedAmount = request.getAmount()
                .multiply(BigDecimal.valueOf(100))
                .intValue();

        JSONObject orderRequest = new JSONObject();
        orderRequest.put("amount", convertedAmount);
        orderRequest.put("currency", "USD");
        orderRequest.put("receipt", "rcpt_" + System.currentTimeMillis() + UUID.randomUUID().toString()
                .replace("-", "").substring(0, 10)
        );

        Order razorpayOrder = razorpayClient.orders.create(orderRequest);

        log.info("Razorpay order created: {}", razorpayOrder.get("id").toString());

        //Save payment record
        Payment payment = Payment.builder()
                .razorPayOrderId(razorpayOrder.get("id").toString())
                .accountNumber(request.getAccountNumber())
                .amount(request.getAmount())
                .currency("USD")
                .paymentStatus(PaymentStatus.CREATED)
                .description(request.getDescription())
                .build();

        Payment savedPayment = paymentRepository.save(payment);

        return new PaymentOrderResponse(
                savedPayment.getId(),
                razorpayOrder.get("id").toString(),
                request.getAmount(),
                "USD",
                "CREATED",
                keyId
        );
    }

    @Override
    public void handleWebhook(Map<String, Object> payload) {
        log.info("Received RazorPay webhook: {}", payload.get("event"));

        String event  = (String) payload.get("event");

        if("payment.captured".equals(event)){
            handlePaymentSuccess(payload);
        }else if ("payment.failed".equals(event)){
            handlePaymentFail(payload);
        }
    }

    private void handlePaymentSuccess(Map<String, Object> payload){
        try{
            Map<String, Object> paymentData = extractPaymentData(payload);
            String orderId = (String) paymentData.get("order_id");
            String paymentId = (String) paymentData.get("id");

            Payment byRazorpayOrderId = paymentRepository.findByRazorPayOrderId(orderId)
                    .orElseThrow(() -> new RuntimeException(
                            "Payment Not Found for Order " + orderId
                    ));

            byRazorpayOrderId.setRazorpayPaymentId(paymentId);
            byRazorpayOrderId.setPaymentStatus(PaymentStatus.COMPLETED);
            paymentRepository.save(byRazorpayOrderId);

            //Publish payment completed event

            Map<String, Object> paymentEvent = new HashMap<>();
            paymentEvent.put("paymentId", byRazorpayOrderId.getId());
            paymentEvent.put("accountNumber", byRazorpayOrderId.getAccountNumber());
            paymentEvent.put("amount", byRazorpayOrderId.getAmount());
            paymentEvent.put("razorpayPaymentId", byRazorpayOrderId.getRazorpayPaymentId());

            kafkaTemplate.send(
                    PaymentConstant.PAYMENT_COMPLETED_TOPIC,
                    byRazorpayOrderId.getId(),
                    paymentEvent
                    );
            log.info("Payment Completed: {}", byRazorpayOrderId.getId());

        } catch (Exception e) {
            log.error("Error handling payment Success: {}", e.getMessage());
        }
    }

    private void handlePaymentFail(Map<String, Object> payload){
        try{
            Map<String, Object> paymentData = extractPaymentData(payload);
            String orderId = (String) paymentData.get("order_id");

            Payment byRazorpayOrderId = paymentRepository.findByRazorPayOrderId(orderId)
                    .orElseThrow(() -> new RuntimeException(
                            "Payment Not Found for Order " + orderId
                    ));

            byRazorpayOrderId.setPaymentStatus(PaymentStatus.FAILED);
            byRazorpayOrderId.setFailureReason("Payment Failed by Razorpay");
            paymentRepository.save(byRazorpayOrderId);

            //Publish payment completed event

            Map<String, Object> paymentEvent = new HashMap<>();
            paymentEvent.put("paymentId", byRazorpayOrderId.getId());
            paymentEvent.put("accountNumber", byRazorpayOrderId.getAccountNumber());
            paymentEvent.put("amount", byRazorpayOrderId.getAmount());
            paymentEvent.put("reason", byRazorpayOrderId.getFailureReason());

            kafkaTemplate.send(
                    PaymentConstant.PAYMENT_FAILED_TOPIC,
                    byRazorpayOrderId.getId(),
                    paymentEvent
            );

            log.warn("Payment Failed: {}", byRazorpayOrderId.getId());

        }catch (Exception e){
            log.error("Error handling Payment failure: {}", e.getMessage());
        }
    }

    private Map<String, Object> extractPaymentData(Map<String, Object> payload){
        Map<String, Object> entity = (Map<String, Object>) payload.get("payload");

        Map<String, Object> paymentWrapper = (Map<String, Object>) entity.get("payment");

        return (Map<String, Object>) paymentWrapper.get("entity");
    }
}
