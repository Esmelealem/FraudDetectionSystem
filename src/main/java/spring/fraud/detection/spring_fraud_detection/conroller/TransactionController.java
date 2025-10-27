package spring.fraud.detection.spring_fraud_detection.conroller;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import spring.fraud.detection.spring_fraud_detection.events.Transaction;

import java.time.LocalDateTime;
import java.util.Random;

@RestController
@RequestMapping("api/transactions")
class TransactionController {
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper mapper= new ObjectMapper();

 public TransactionController(KafkaTemplate<String, String> kafkaTemplate){
    this.kafkaTemplate=kafkaTemplate;
    }
    @PostMapping
    public String sendTransaction() throws Exception{
        for (int i = 0; i < 50; i++) {
            String transactionId="txn-"+System.currentTimeMillis()+"_"+i;
            Random random = new Random();
            double rValue = random.nextDouble();
            double amount=8000 + rValue * (11000-8000);
            Transaction txn= new Transaction(transactionId, "Users_"+i, amount, LocalDateTime.now().toString());
            String txnJson=mapper.writeValueAsString(txn);
            kafkaTemplate.send("Transactions",transactionId, txnJson);
            }
        return "Transaction has sent to kafka";
        }
    }

