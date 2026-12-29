package ru.practicum.marketplace.client;

import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.confluent.kafka.schemaregistry.json.JsonSchemaUtils;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.core.io.Resource;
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
    private final JsonNode schema;
    private final String topic;

    ClientCommands(ObjectMapper objectMapper, KafkaTemplate<String, JsonNode> kafkaTemplate,
                   FileQueries fileQueries,
                   @Value("classpath:client-requests.json") Resource schemaFile,
                   @Value("${client.topic}") String topic) throws IOException {
        this.objectMapper = objectMapper;
        this.kafkaTemplate = kafkaTemplate;
        this.fileQueries = fileQueries;
        this.topic = topic;
        try (InputStream input = schemaFile.getInputStream()) {
            this.schema = objectMapper.readTree(input);
        }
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
            throws InterruptedException {
        var event = objectMapper.createObjectNode()
                .put("request_id", requestId)
                .put("type", type)
                .put("timestamp", Instant.now().toString())
                .put(field, value);
        try {
            kafkaTemplate.send(topic, key, JsonSchemaUtils.envelope(schema, event)).get();
        } catch (ExecutionException | RuntimeException e) {
            throw new IllegalStateException("Не удалось отправить запрос " + requestId + " в топик " + topic, e);
        }
    }
}
