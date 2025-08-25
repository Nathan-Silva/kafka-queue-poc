package br.com.spring.queuesforkafka.consumer;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class QueueKafkaConsumer {

    private final String consumerName;

    public QueueKafkaConsumer(){
        this.consumerName = "Consumer-" + System.currentTimeMillis();
    }

    @KafkaListener(
            topics = "T1",
            containerFactory = "shareKafkaListenerContainerFactory"
    )
    public void consume(String message) {
        System.out.println(consumerName + " recebeu: " + message);
        try {
            Thread.sleep(10000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
