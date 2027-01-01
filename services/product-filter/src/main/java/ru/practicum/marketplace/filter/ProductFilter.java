package ru.practicum.marketplace.filter;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.state.Stores;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class ProductFilter {
    private static final Logger log = LoggerFactory.getLogger(ProductFilter.class);
    static final String RAW_TOPIC = "shop.products.raw";
    static final String ALLOWED_TOPIC = "shop.products.allowed";
    static final String BLOCKLIST_TOPIC = "shop.products.blocklist";
    static final String APPLICATION_ID = "product-filter";
    private static final String USAGE = "Usage: java -jar app.jar <kafka.properties> run|list|block <product_id>|unblock <product_id>";

    private ProductFilter() {}

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            throw new IllegalArgumentException(USAGE);
        }
        String command = args[1];
        boolean update = command.equals("block") || command.equals("unblock");
        if (update ? args.length != 3 || args[2].isBlank() : args.length != 2) {
            throw new IllegalArgumentException(USAGE);
        }

        var kafka = new Properties();
        try (var input = Files.newInputStream(Path.of(args[0]))) {
            kafka.load(input);
        }
        switch (command) {
            case "run" -> run(kafka);
            case "list" -> Blocklist.list(kafka);
            case "block", "unblock" -> Blocklist.update(kafka, args[2], command.equals("block"));
            default -> throw new IllegalArgumentException(USAGE);
        }
    }

    private static void run(Properties kafka) throws InterruptedException {
        kafka.setProperty(StreamsConfig.APPLICATION_ID_CONFIG, APPLICATION_ID);
        // All sources and the output are provisioned by start.sh.
        kafka.setProperty(StreamsConfig.REPLICATION_FACTOR_CONFIG, "3");
        var failed = new CountDownLatch(1);
        try (var streams = new KafkaStreams(topology(), kafka)) {
            streams.setStateListener((state, previous) -> {
                log.info("Product filter state: {} -> {}", previous, state);
                if (state == KafkaStreams.State.ERROR) {
                    failed.countDown();
                }
            });
            Runtime.getRuntime().addShutdownHook(new Thread(
                    () -> streams.close(Duration.ofSeconds(20)), "product-filter-shutdown"));
            streams.start();
            failed.await();
            throw new IllegalStateException("Product filter stopped in ERROR state");
        }
    }

    static Topology topology() {
        var builder = new StreamsBuilder();
        var blocklist = builder.globalTable(BLOCKLIST_TOPIC, Consumed.with(Serdes.String(), Serdes.String()),
                Materialized.as(Stores.inMemoryKeyValueStore("product-blocklist")));

        // The serialized product value includes its Schema Registry ID.
        builder.stream(RAW_TOPIC, Consumed.with(Serdes.String(), Serdes.ByteArray()))
                .filter((id, product) -> id != null && !id.isBlank() && product != null)
                .leftJoin(blocklist, (id, product) -> id, (product, blocked) -> blocked == null ? product : null)
                .filter((id, product) -> product != null)
                .to(ALLOWED_TOPIC, Produced.with(Serdes.String(), Serdes.ByteArray()));

        return builder.build();
    }
}
