package spring.fraud.detection.spring_fraud_detection.stream;


import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import spring.fraud.detection.spring_fraud_detection.events.Transaction;

@Configuration
@EnableKafkaStreams
public class FraudDetectionStream {
    private static final Logger log = LoggerFactory.getLogger(FraudDetectionStream.class);

    @Bean
    public KStream<String, String> fraudDetectStream(StreamsBuilder builder) {
        KStream<String, String> transactionStream = builder.stream("Transactions");
        KStream<String, String> fraudTransactionResult = transactionStream.filter((key, value) -> isSuspicious(value))
                .peek((key, value) -> {
                    log.warn("⚠️ FRAUD ALERT - transactionId={} , value={}", key, value);
                });
        fraudTransactionResult.to("fraud-alerts");
        return fraudTransactionResult;
    }
    private boolean isSuspicious(String value) {
        try {
            Transaction transaction = new ObjectMapper().readValue(value, Transaction.class);
            return transaction.amount() > 10000;
        } catch (Exception e) {
            return false;
        }
    }
}
