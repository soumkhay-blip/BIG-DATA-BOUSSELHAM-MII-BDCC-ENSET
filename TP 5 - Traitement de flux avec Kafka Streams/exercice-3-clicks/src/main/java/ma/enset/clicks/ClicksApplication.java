package ma.enset.clicks;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafkaStreams;

@SpringBootApplication
@EnableKafkaStreams   // active le support Kafka Streams de Spring
public class ClicksApplication {
    public static void main(String[] args) {
        SpringApplication.run(ClicksApplication.class, args);
    }
}
