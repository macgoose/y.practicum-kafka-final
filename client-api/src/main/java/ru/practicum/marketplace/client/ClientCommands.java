package ru.practicum.marketplace.client;

import java.io.IOException;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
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
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final FileQueries fileQueries;
    private final String topic;

    ClientCommands(ObjectMapper objectMapper, KafkaTemplate<String, String> kafkaTemplate,
                   FileQueries fileQueries, @Value("${client.topic}") String topic) {
        this.objectMapper = objectMapper;
        this.kafkaTemplate = kafkaTemplate;
        this.fileQueries = fileQueries;
        this.topic = topic;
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
            throws JsonProcessingException, InterruptedException {
        var event = objectMapper.createObjectNode()
                .put("request_id", requestId)
                .put("type", type)
                .put("timestamp", Instant.now().toString())
                .put(field, value);
        String payload = objectMapper.writeValueAsString(event);
        try {
            kafkaTemplate.send(topic, key, payload).get();
        } catch (ExecutionException | RuntimeException e) {
            throw new IllegalStateException("Не удалось отправить запрос " + requestId + " в топик " + topic, e);
        }
    }
}
