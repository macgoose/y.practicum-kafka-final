package ru.practicum.marketplace.recommendations;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Properties;
import java.util.concurrent.ExecutionException;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.schemaregistry.json.JsonSchemaUtils;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializer;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class RecommendationsPublisher {
    private static final Logger log = LoggerFactory.getLogger(RecommendationsPublisher.class);
    private static final String TOPIC = "client.recommendations";
    private static final ObjectMapper json = new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private RecommendationsPublisher() {}

    public static void main(String[] args) throws IOException, RestClientException, InterruptedException {
        if (args.length == 4 && "--watch".equals(args[2])) {
            watch(args, new Path(args[3]));
            return;
        }
        if (args.length != 3) {
            throw new IllegalArgumentException("Usage: java -jar app.jar <kafka.properties> <registry-url> <hdfs-result-uri>");
        }

        var directory = new Path(args[2]);
        if (!"hdfs".equals(directory.toUri().getScheme()) || directory.toUri().getAuthority() == null) {
            throw new IllegalArgumentException("Specify a full hdfs:// URI for the Spark result");
        }
        try (var hdfs = FileSystem.newInstance(directory.toUri(), new Configuration())) {
            publish(args, hdfs, directory);
        }
    }

    private static void watch(String[] args, Path root) throws IOException, InterruptedException {
        var outbox = new Path(root, "outbox");
        var published = new Path(root, "published");
        try (var hdfs = FileSystem.newInstance(root.toUri(), new Configuration())) {
            hdfs.mkdirs(outbox);
            hdfs.mkdirs(published);
            while (true) {
                try {
                    for (var batch : hdfs.listStatus(outbox)) {
                        var directory = batch.getPath();
                        if (!batch.isDirectory() || !hdfs.exists(new Path(directory, "_SUCCESS"))) {
                            continue;
                        }
                        publish(args, hdfs, directory);
                        if (!hdfs.rename(directory, new Path(published, directory.getName()))) {
                            throw new IOException("Cannot archive " + directory);
                        }
                    }
                } catch (IOException | RestClientException | RuntimeException e) {
                    log.error("Publication failed, retrying in 5 seconds", e);
                    Thread.sleep(5000);
                    continue;
                }
                Thread.sleep(1000);
            }
        }
    }

    private static void publish(String[] args, FileSystem hdfs, Path directory)
            throws IOException, RestClientException, InterruptedException {
        var marker = new Path(directory, "_SUCCESS");
        if (!hdfs.exists(marker) || !hdfs.getFileStatus(marker).isFile()) {
            throw new IOException("Spark completion marker missing: " + marker);
        }
        var kafka = new Properties();
        try (var input = Files.newInputStream(java.nio.file.Path.of(args[0]))) {
            kafka.load(input);
        }
        kafka.setProperty("acks", "all");
        kafka.setProperty("enable.idempotence", "true");
        kafka.setProperty("key.serializer", StringSerializer.class.getName());
        kafka.setProperty("value.serializer", KafkaJsonSchemaSerializer.class.getName());
        kafka.setProperty("schema.registry.url", args[1]);
        kafka.setProperty("auto.register.schemas", "false");
        kafka.setProperty("normalize.schemas", "true");
        kafka.setProperty("json.fail.invalid.schema", "true");
        try (var registry = new CachedSchemaRegistryClient(args[1], 1);
             var producer = new KafkaProducer<String, JsonNode>(kafka)) {
            var schema = json.readTree(registry.getLatestSchemaMetadata(TOPIC + "-value").getSchema());
            long published = 0;
            for (var file : hdfs.listStatus(directory, path -> path.getName().startsWith("part-"))) {
                if (file.isFile()) {
                    published += publishFile(hdfs, file.getPath(), producer, schema);
                }
            }
            log.info("Published {} recommendations from {} to {}", published, directory, TOPIC);
        }
    }

    private static long publishFile(FileSystem hdfs, Path path, KafkaProducer<String, JsonNode> producer,
                                    JsonNode schema) throws IOException, InterruptedException {
        long lineNumber = 0;
        try (var reader = new BufferedReader(new InputStreamReader(hdfs.open(path), StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                lineNumber++;
                try {
                    var value = json.readTree(line);
                    var userId = value.path("user_id");
                    if (!userId.isTextual() || userId.textValue().isBlank()) {
                        throw new IllegalArgumentException("Expected a nonblank user_id");
                    }
                    var record = new ProducerRecord<String, JsonNode>(
                            TOPIC, userId.textValue(), JsonSchemaUtils.envelope(schema, value));
                    producer.send(record).get();
                } catch (IOException | ExecutionException | RuntimeException e) {
                    throw new IOException("Could not publish recommendation from " + path + ":" + lineNumber, e);
                }
            }
        }
        return lineNumber;
    }
}
