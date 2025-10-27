package spring.fraud.detection.spring_fraud_detection.events;

public record Transaction(
        String transactionId,
        String userId,
        double amount,
        String timestamp
) {
}
