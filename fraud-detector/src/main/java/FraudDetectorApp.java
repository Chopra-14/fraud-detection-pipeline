import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.*;

import io.javalin.Javalin;

import java.time.Duration;
import java.time.Instant;
import java.util.*;

public class FraudDetectorApp {

    public static void main(String[] args) {

        Properties props = new Properties();

        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "fraud-detector-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");

        // ✅ Exactly Once
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);

        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 100);
        props.put(StreamsConfig.CACHE_MAX_BYTES_BUFFERING_CONFIG, 0);

        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        StreamsBuilder builder = new StreamsBuilder();

        // 🟢 STREAM + TABLE
        KStream<String, String> transactions = builder.stream("raw-transactions");
        KTable<String, String> fraudsters = builder.table("known-fraudsters");

        // 🟢 JOIN
        KStream<String, String> joined = transactions.leftJoin(
                fraudsters,
                (txn, fraud) -> (fraud != null) ? "KNOWN_FRAUD|" + txn : "NORMAL|" + txn
        );

        // 🟢 EXTRACT CARD ID AS KEY
        KStream<String, String> keyedStream = joined.selectKey((key, value) -> {
            try {
                return value.split("card_id")[1]
                        .split(",")[0]
                        .replaceAll("[^a-zA-Z0-9_]", "");
            } catch (Exception e) {
                return "unknown";
            }
        });

        // 🟢 JOIN ALERTS
        KStream<String, String> joinFraudAlerts = joined
                .filter((key, value) -> value.startsWith("KNOWN_FRAUD"))
                .map((key, value) -> {

                    String cardId = "unknown";
                    try {
                        cardId = value.split("card_id")[1]
                                .split(",")[0]
                                .replaceAll("[^a-zA-Z0-9_]", "");
                    } catch (Exception e) {}

                    String json = "{"
                            + "\"card_id\":\"" + cardId + "\","
                            + "\"alert_type\":\"known_fraud\""
                            + "}";

                    return KeyValue.pair(cardId, json);
                });

        // 🟢 WINDOW (10 min + 2 min grace)
        TimeWindows window = TimeWindows.ofSizeAndGrace(
                Duration.ofMinutes(10),
                Duration.ofMinutes(2)
        );

        KGroupedStream<String, String> grouped = keyedStream.groupByKey();

        KTable<Windowed<String>, String> aggregated = grouped
                .windowedBy(window)
                .aggregate(
                        () -> "0|",
                        (key, value, aggregate) -> {

                            String[] parts = aggregate.split("\\|");
                            int count = Integer.parseInt(parts[0]);

                            Set<String> merchants = new HashSet<>();
                            if (parts.length > 1 && !parts[1].isEmpty()) {
                                merchants.addAll(Arrays.asList(parts[1].split(",")));
                            }

                            count++;

                            try {
                                String merchant = value.split("merchant_id")[1]
                                        .split(",")[0]
                                        .replaceAll("[^a-zA-Z0-9_]", "");
                                merchants.add(merchant);
                            } catch (Exception e) {}

                            return count + "|" + String.join(",", merchants);
                        },
                        Materialized.<String, String, WindowStore<Bytes, byte[]>>as("fraud-store")
                                .withKeySerde(Serdes.String())
                                .withValueSerde(Serdes.String())
                );

        // 🟢 WINDOW FRAUD ALERTS
        KStream<String, String> windowFraudAlerts = aggregated
                .toStream()
                .filter((key, value) -> {

                    String[] parts = value.split("\\|");
                    int count = Integer.parseInt(parts[0]);

                    int merchantCount = parts.length > 1 && !parts[1].isEmpty()
                            ? parts[1].split(",").length
                            : 0;

                    return count >= 3 && merchantCount >= 2;
                })
                .map((key, value) -> {

                    int count = Integer.parseInt(value.split("\\|")[0]);

                    String json = "{"
                            + "\"card_id\":\"" + key.key() + "\","
                            + "\"alert_type\":\"windowed_fraud\","
                            + "\"transaction_count\":" + count
                            + "}";

                    return KeyValue.pair(key.key(), json);
                });

        // 🟢 MERGE ALERTS
        KStream<String, String> finalAlerts = joinFraudAlerts.merge(windowFraudAlerts);

        finalAlerts.foreach((k, v) -> System.out.println(v));
        finalAlerts.to("fraud-alerts");

        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        streams.start();

        // 🟢 API (FIXED VERSION)
        Javalin app = Javalin.create().start(7000);

        app.get("/card-state/:card_id", ctx -> {

            try {

                // ✅ WAIT UNTIL STREAM IS READY
                if (streams.state() != KafkaStreams.State.RUNNING) {
                    ctx.result("Kafka Streams not ready yet. Please wait...");
                    return;
                }

                String cardId = ctx.pathParam("card_id");

                ReadOnlyWindowStore<String, String> store =
                        streams.store(
                                StoreQueryParameters.fromNameAndType(
                                        "fraud-store",
                                        QueryableStoreTypes.windowStore()
                                )
                        );

                Instant fromTime = Instant.now().minusSeconds(600);
                Instant toTime = Instant.now();

                WindowStoreIterator<String> results =
                        store.fetch(cardId, fromTime, toTime);

                List<String> response = new ArrayList<>();

                while (results.hasNext()) {
                    KeyValue<Long, String> entry = results.next();
                    response.add(entry.value);
                }

                ctx.json(response);

            } catch (Exception e) {
                ctx.result("Error: " + e.getMessage());
            }
        });

        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
    }
}