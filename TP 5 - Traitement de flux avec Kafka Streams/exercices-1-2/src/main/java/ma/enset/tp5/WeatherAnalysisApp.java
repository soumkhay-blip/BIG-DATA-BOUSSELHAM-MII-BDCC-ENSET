package ma.enset.tp5;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;

import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Properties;

/**
 * Exercice 2 : lit weather-data (station,temperature,humidity), garde les
 * temperatures > 30 C, convertit en Fahrenheit, regroupe par station et calcule
 * les moyennes, puis publie dans station-averages.
 *
 * Concepts : KStream -> KGroupedStream (groupByKey) -> KTable (aggregate).
 * L'accumulateur est encode en chaine "sommeTemp,sommeHum,nombre" afin de
 * n'utiliser que des Serdes String (pas de serde personnalise).
 */
public class WeatherAnalysisApp {

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "weather-analysis-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        StreamsBuilder builder = new StreamsBuilder();
        KStream<String, String> input = builder.stream("weather-data");

        // 1+2+3+4 : parser, filtrer (>30 C), convertir en Fahrenheit.
        // flatMap permet d'ignorer les lignes mal formees (renvoie une liste vide).
        KStream<String, String> filtre = input.flatMap((key, value) -> {
            try {
                String[] champs = value.split(",");
                String station = champs[0].trim();
                double tempC = Double.parseDouble(champs[1].trim());
                double humidite = Double.parseDouble(champs[2].trim());
                if (tempC > 30.0) {
                    double tempF = tempC * 9.0 / 5.0 + 32.0;
                    // valeur = "tempF,humidite", cle = station
                    return List.of(KeyValue.pair(station, tempF + "," + humidite));
                }
                return Collections.emptyList();
            } catch (Exception e) {
                System.err.println("Message mal forme ignore : " + value);
                return Collections.emptyList();
            }
        });

        // 5+6 : regrouper par station (KGroupedStream) et agreger (KTable)
        KTable<String, String> moyennes = filtre
                .groupByKey()
                .aggregate(
                        () -> "0,0,0",  // sommeTemp, sommeHum, nombre
                        (station, valeur, acc) -> {
                            String[] v = valeur.split(",");
                            String[] a = acc.split(",");
                            double sommeT = Double.parseDouble(a[0]) + Double.parseDouble(v[0]);
                            double sommeH = Double.parseDouble(a[1]) + Double.parseDouble(v[1]);
                            long n = Long.parseLong(a[2]) + 1;
                            return sommeT + "," + sommeH + "," + n;
                        },
                        Materialized.with(Serdes.String(), Serdes.String())
                );

        // 7 : formater et publier dans station-averages
        moyennes.toStream()
                .mapValues(acc -> {
                    String[] a = acc.split(",");
                    double sommeT = Double.parseDouble(a[0]);
                    double sommeH = Double.parseDouble(a[1]);
                    long n = Long.parseLong(a[2]);
                    return String.format(Locale.US,
                            "Temperature moyenne = %.1f F , Humidite moyenne = %.1f %%",
                            sommeT / n, sommeH / n);
                })
                .to("station-averages");

        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
        streams.start();
        System.out.println(">>> WeatherAnalysisApp demarre. Ctrl+C pour arreter.");
    }
}
