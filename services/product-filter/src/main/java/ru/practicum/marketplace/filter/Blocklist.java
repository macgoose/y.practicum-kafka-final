package ru.practicum.marketplace.filter;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

final class Blocklist {
    private static final Duration LIST_TIMEOUT = Duration.ofSeconds(30);

    private Blocklist() {}

    static void update(Properties kafka, String productId, boolean blocked)
            throws InterruptedException, ExecutionException {
        kafka.setProperty("acks", "all");
        kafka.setProperty("enable.idempotence", "true");
        try (var producer = new KafkaProducer<>(kafka, new StringSerializer(), new StringSerializer())) {
            var record = new ProducerRecord<>(ProductFilter.BLOCKLIST_TOPIC, productId, blocked ? "blocked" : null);
            producer.send(record).get();
        }
    }

    static void list(Properties kafka) {
        kafka.setProperty("enable.auto.commit", "false");
        kafka.setProperty("auto.offset.reset", "earliest");
        kafka.setProperty("default.api.timeout.ms", Long.toString(LIST_TIMEOUT.toMillis()));
        try (var consumer = new KafkaConsumer<>(kafka, new StringDeserializer(), new StringDeserializer())) {
            List<TopicPartition> partitions = consumer.partitionsFor(ProductFilter.BLOCKLIST_TOPIC).stream()
                    .map(p -> new TopicPartition(p.topic(), p.partition()))
                    .toList();
            if (partitions.isEmpty()) {
                throw new IllegalStateException("Blocklist topic has no partitions");
            }
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            var endOffsets = consumer.endOffsets(partitions);
            var blockedIds = new TreeSet<String>();
            long deadline = System.nanoTime() + LIST_TIMEOUT.toNanos();
            while (partitions.stream().anyMatch(p -> consumer.position(p) < endOffsets.get(p))) {
                if (System.nanoTime() >= deadline) {
                    throw new IllegalStateException("Timed out reading the blocklist");
                }
                for (var record : consumer.poll(Duration.ofMillis(500))) {
                    var partition = new TopicPartition(record.topic(), record.partition());
                    if (record.key() == null || record.offset() >= endOffsets.get(partition)) {
                        continue;
                    }
                    if (record.value() == null) {
                        blockedIds.remove(record.key());
                    } else {
                        blockedIds.add(record.key());
                    }
                }
            }
            blockedIds.forEach(System.out::println);
        }
    }
}
