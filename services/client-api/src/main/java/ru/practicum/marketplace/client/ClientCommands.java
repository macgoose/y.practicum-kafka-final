package ru.practicum.marketplace.client;

import java.io.IOException;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.schemaregistry.json.JsonSchemaUtils;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
class ClientCommands implements ApplicationRunner {

    private static final String USAGE = """
            java -jar client-api.jar search "название товара"
            java -jar client-api.jar recommendations user-42
            """;

    private final ObjectMapper objectMapper;
    private final KafkaTemplate<String, JsonNode> kafkaTemplate;
    private final FileQueries fileQueries;
    private final String topic;
    private final String registryUrl;
    private final int schemaVersion;

    ClientCommands(ObjectMapper objectMapper, KafkaTemplate<String, JsonNode> kafkaTemplate,
                   FileQueries fileQueries,
                   @Value("${client.topic}") String topic,
                   @Value("${spring.kafka.producer.properties.schema.registry.url}") String registryUrl,
                   @Value("${client.schema-version}") int schemaVersion) {
        this.objectMapper = objectMapper;
        this.kafkaTemplate = kafkaTemplate;
        this.fileQueries = fileQueries;
        this.topic = topic;
        this.registryUrl = registryUrl;
        this.schemaVersion = schemaVersion;
    }

    @Override
    public void run(ApplicationArguments arguments) throws IOException, InterruptedException {
        var args = arguments.getNonOptionArgs();
        if (arguments.containsOption("help")) {
            System.out.print(USAGE);
            return;
        }
        if (args.size() != 2 || args.get(1).isBlank()) {
            throw new IllegalArgumentException("Укажите команду и аргумент.\n" + USAGE);
        }

        String argument = args.get(1).strip();
        String requestId = UUID.randomUUID().toString();
        JsonNode result;
        switch (args.getFirst()) {
            case "search" -> {
                publish(requestId, requestId, "PRODUCT_SEARCH", "query", argument);
                result = fileQueries.search(argument);
            }
            case "recommendations" -> {
                publish(requestId, argument, "RECOMMENDATIONS_REQUESTED", "user_id", argument);
                result = fileQueries.recommendations(argument);
            }
            default -> throw new IllegalArgumentException("Неизвестная команда " + args.getFirst() + "\n" + USAGE);
        }
        System.out.println(objectMapper.writeValueAsString(result));
    }

    private void publish(String requestId, String key, String type, String field, String value)
            throws IOException, InterruptedException {
        var event = objectMapper.createObjectNode()
                .put("request_id", requestId)
                .put("type", type)
                .put("timestamp", Instant.now().toString())
                .put(field, value);
        JsonNode schema = loadSchema();
        try {
            kafkaTemplate.send(topic, key, JsonSchemaUtils.envelope(schema, event)).get();
        } catch (ExecutionException | RuntimeException e) {
            throw new IllegalStateException("Не удалось отправить запрос " + requestId + " в топик " + topic, e);
        }
    }

    private JsonNode loadSchema() throws IOException {
        String subject = topic + "-value";
        try (var registry = new CachedSchemaRegistryClient(registryUrl, 1)) {
            return objectMapper.readTree(registry.getSchemaMetadata(subject, schemaVersion).getSchema());
        } catch (IOException | RestClientException e) {
            throw new IOException("Не удалось загрузить схему " + subject + " версии " + schemaVersion, e);
        }
    }
}
