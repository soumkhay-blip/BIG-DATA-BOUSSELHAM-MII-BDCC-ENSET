package ma.enset.clicks;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
public class ClickController {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ClickCountConsumer countConsumer;

    public ClickController(KafkaTemplate<String, String> kafkaTemplate,
                           ClickCountConsumer countConsumer) {
        this.kafkaTemplate = kafkaTemplate;
        this.countConsumer = countConsumer;
    }

    /** Chaque clic envoie un evenement (cle = userId, valeur = "click") dans le topic clicks. */
    @PostMapping("/clicks")
    public String click(@RequestParam(defaultValue = "user1") String userId) {
        kafkaTemplate.send("clicks", userId, "click");
        return "ok";
    }

    /** Consultation des compteurs : par utilisateur + total global. */
    @GetMapping("/clicks/count")
    public Map<String, Object> count() {
        return countConsumer.getCounts();
    }
}
