package ma.enset.tp5;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.KStream;

import java.util.List;
import java.util.Properties;

/**
 * Exercice 1 : lit text-input, nettoie et valide chaque message, puis route
 * vers text-clean (valide) ou text-dead-letter (invalide).
 */
public class TextCleaningApp {

    private static final List<String> MOTS_INTERDITS = List.of("HACK", "SPAM", "XXX");

    /** Nettoyage : trim, espaces multiples -> un seul, majuscules. */
    static String nettoyer(String message) {
        if (message == null) return "";
        return message.trim().replaceAll("\\s+", " ").toUpperCase();
    }

    /** Validation : non vide, <= 100 caracteres, sans mot interdit. */
    static boolean estValide(String message) {
        if (message == null || message.isBlank()) return false;
        if (message.length() > 100) return false;
        for (String mot : MOTS_INTERDITS) {
            if (message.contains(mot)) return false;
        }
        return true;
    }

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "text-cleaning-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        StreamsBuilder builder = new StreamsBuilder();
        KStream<String, String> input = builder.stream("text-input");

        // 1. nettoyage
        KStream<String, String> nettoye = input.mapValues(TextCleaningApp::nettoyer);

        // 2. routage selon la validite
        nettoye.filter((k, v) -> estValide(v)).to("text-clean");
        nettoye.filter((k, v) -> !estValide(v)).to("text-dead-letter");

        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        // arret propre
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
        streams.start();
        System.out.println(">>> TextCleaningApp demarre. Ctrl+C pour arreter.");
    }
}
