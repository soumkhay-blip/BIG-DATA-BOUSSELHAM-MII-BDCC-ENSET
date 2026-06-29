package ma.enset.clicks;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Produced;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Consomme le topic clicks, compte les clics PAR UTILISATEUR (Variante 2),
 * et publie le resultat dans click-counts (cle = userId, valeur = nombre).
 */
@Configuration
public class ClickStreamProcessor {

    @Bean
    public KStream<String, String> clickStream(StreamsBuilder builder) {
        KStream<String, String> clicks = builder.stream("clicks");

        // comptage par cle (utilisateur) -> KTable
        KTable<String, Long> comptageParUtilisateur = clicks.groupByKey().count();

        // publication dans click-counts (valeur convertie en String)
        comptageParUtilisateur.toStream()
                .mapValues(String::valueOf)
                .to("click-counts", Produced.with(Serdes.String(), Serdes.String()));

        return clicks;
    }
}
