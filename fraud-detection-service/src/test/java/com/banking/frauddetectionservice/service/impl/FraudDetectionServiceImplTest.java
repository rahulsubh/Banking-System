package com.banking.frauddetectionservice.service.impl;

import com.banking.frauddetectionservice.client.AccountServiceClient;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class FraudDetectionServiceImplTest {

    private final Map<String, String> redisValues = new HashMap<>();
    private FraudDetectionServiceImpl service;

    @SuppressWarnings("unchecked")
    @BeforeEach
    void setUp() {
        RedisTemplate<String, String> redisTemplate = mock(RedisTemplate.class);
        ValueOperations<String, String> valueOperations = mock(ValueOperations.class);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(anyString()))
                .thenAnswer(invocation -> redisValues.get(invocation.getArgument(0)));
        doAnswer(invocation -> {
            redisValues.put(invocation.getArgument(0), invocation.getArgument(1));
            return null;
        }).when(valueOperations).set(anyString(), anyString());

        service = new FraudDetectionServiceImpl(
                mock(AccountServiceClient.class),
                mock(KafkaTemplate.class),
                redisTemplate
        );
        ReflectionTestUtils.setField(service, "suspiciousAmountMultiplier", 3.0);
    }

    @Test
    void keepsAcceptedAverageStableAndDoesNotIncludeSuspiciousAmounts() {
        String accountNumber = "account-1";
        String averageKey = "fraud:avg_amount:v2:" + accountNumber;
        String countKey = "fraud:avg_count:v2:" + accountNumber;
        redisValues.put("fraud:avg_amount" + accountNumber, "18.75");

        assertFalse(service.isAmountSuspicious(accountNumber, new BigDecimal("100")));
        assertTrue(service.isAmountSuspicious(accountNumber, new BigDecimal("600")));
        assertFalse(service.isAmountSuspicious(accountNumber, new BigDecimal("200")));

        assertEquals("150.00", redisValues.get(averageKey));
        assertEquals("2", redisValues.get(countKey));
        assertTrue(service.isAmountSuspicious(accountNumber, new BigDecimal("500")));
        assertEquals("150.00", redisValues.get(averageKey));
    }
}
