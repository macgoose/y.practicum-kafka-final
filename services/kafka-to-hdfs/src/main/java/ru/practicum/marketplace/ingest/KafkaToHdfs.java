package ru.practicum.marketplace.ingest;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializer;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileContext;
import org.apache.hadoop.fs.Path;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class KafkaToHdfs {

    private static final Logger log = LoggerFactory.getLogger(KafkaToHdfs.class);
    private static final String PRODUCTS = "primary.shop.products.allowed.v2";
    private static final String REQUESTS = "primary.client.requests.v2";
    private static final ObjectMapper json = new ObjectMapper();

    private KafkaToHdfs() {
    }

    public static void main(String[] args) throws IOException {
        if (args.length != 3) {
            throw new IllegalArgumentException("Usage: java -jar app.jar <kafka.properties> <hdfs-uri> <registry-url>");
        }

        Properties kafka = new Properties();
        try (var input = Files.newInputStream(java.nio.file.Path.of(args[0]))) {
            kafka.load(input);
        }
        kafka.setProperty("enable.auto.commit", "false");
        var hdfs = new HdfsBatchWriter(FileContext.getFileContext(URI.create(args[1]), new Configuration()));
        var stopped = new CountDownLatch(1);
        try (var decoder = new KafkaJsonSchemaDeserializer<JsonNode>();
             var consumer = new KafkaConsumer<>(kafka, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            decoder.configure(Map.of("schema.registry.url", args[2], "json.value.type", JsonNode.class.getName()), false);

            Thread shutdown = new Thread(() -> {
                consumer.wakeup();
                try {
                    stopped.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            Runtime.getRuntime().addShutdownHook(shutdown);
            consumer.subscribe(List.of(PRODUCTS, REQUESTS));
            log.info("Reading {} and {} into {}", PRODUCTS, REQUESTS, args[1]);

            while (true) {
                var records = consumer.poll(Duration.ofSeconds(1));
                if (records.isEmpty()) {
                    continue;
                }

                Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
                for (TopicPartition partition : records.partitions()) {
                    var batch = records.records(partition);
                    String dataset = partition.topic().equals(PRODUCTS) ? "products-v2" : "client-requests";
                    var directory = new Path("/analytics/" + dataset + "/partition-" + partition.partition());
                    var range = batch.getFirst().offset() + "-" + batch.getLast().offset();
                    var rows = new ArrayList<ObjectNode>(batch.size());
                    for (var record : batch) {
                        rows.add(decodeRecord(decoder, partition, record));
                    }
                    hdfs.write(directory, range, rows);
                    offsets.put(partition, new OffsetAndMetadata(batch.getLast().offset() + 1));
                }
                consumer.commitSync(offsets);
                log.info("Committed {} records to Kafka after writing them to HDFS", records.count());
            }
        } catch (WakeupException e) {
            log.info("Kafka-to-HDFS service stopped");
        } finally {
            stopped.countDown();
        }
    }

    private static ObjectNode decodeRecord(KafkaJsonSchemaDeserializer<JsonNode> decoder, TopicPartition partition,
                                           ConsumerRecord<byte[], byte[]> record) throws IOException {
        JsonNode payload = decoder.deserialize(record.topic(), record.headers(), record.value());
        if (payload == null || !payload.isObject()) {
            throw new IOException("Expected a JSON object in " + partition + " at offset " + record.offset());
        }
        var row = json.createObjectNode()
                .put("topic", record.topic())
                .put("partition", record.partition())
                .put("offset", record.offset());
        row.set("payload", payload);
        return row;
    }
}
