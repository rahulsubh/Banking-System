package com.banking.frauddetectionservice.service;

import java.util.Map;

public interface FraudDetectionService {
    void checkTransaction(Map<String, Object> payload);
}
