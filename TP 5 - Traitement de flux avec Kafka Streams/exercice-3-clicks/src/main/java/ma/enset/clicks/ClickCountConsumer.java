package ma.enset.clicks;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Lit le topic click-counts et garde les compteurs a jour en memoire,
 * exposes ensuite par l'API REST.
 */
@Component
public class ClickCountConsumer {

    private final Map<String, Long> compteurs = new ConcurrentHashMap<>();

    @KafkaListener(topics = "click-counts", groupId = "clicks-rest")
    public void consume(ConsumerRecord<String, String> record) {
        if (record.value() != null) {
            compteurs.put(record.key(), Long.parseLong(record.value()));
        }
    }

    /** Renvoie le detail par utilisateur + le total global. */
    public Map<String, Object> getCounts() {
        Map<String, Object> resultat = new LinkedHashMap<>(compteurs);
        long total = compteurs.values().stream().mapToLong(Long::longValue).sum();
        resultat.put("totalClicks", total);
        return resultat;
    }
}
