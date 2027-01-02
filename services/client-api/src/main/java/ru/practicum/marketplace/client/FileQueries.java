package ru.practicum.marketplace.client;

import java.io.BufferedInputStream;
import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.NoSuchFileException;
import java.time.Duration;
import java.util.Locale;
import java.util.function.Consumer;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.node.ArrayNode;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.Resource;
import org.springframework.stereotype.Component;

@Component
class FileQueries {

    private final ObjectMapper objectMapper;
    private final ObjectReader jsonReader;
    private final Resource productsFile;
    private final Resource recommendationsFile;
    private final Duration timeout;

    FileQueries(ObjectMapper objectMapper, @Value("${client.products-file}") Resource productsFile,
                @Value("${client.recommendations-file}") Resource recommendationsFile,
                @Value("${client.timeout-seconds:180}") long timeoutSeconds) {
        this.timeout = Duration.ofSeconds(timeoutSeconds);
        this.objectMapper = objectMapper;
        this.jsonReader = objectMapper.reader()
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .with(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
        this.productsFile = productsFile;
        this.recommendationsFile = recommendationsFile;
    }

    ArrayNode search(String query) throws IOException {
        String normalizedQuery = query.toLowerCase(Locale.ROOT);
        ArrayNode matches = objectMapper.createArrayNode();
        if (!productsFile.exists()) {
            return matches;
        }
        readObjects(productsFile, product -> {
            String name = requiredText(product, "name");
            if (name.toLowerCase(Locale.ROOT).contains(normalizedQuery)) {
                matches.add(product);
            }
        });
        return matches;
    }

    ArrayNode awaitRecommendations(String userId, String requestId) throws IOException, InterruptedException {
        long start = System.nanoTime();
        long offset = 0;
        do {
            try (var input = recommendationsFile.getInputStream()) {
                input.skipNBytes(offset);
                var line = new ByteArrayOutputStream();
                var reader = new BufferedInputStream(input);
                for (int b; (b = reader.read()) != -1;) {
                    if (b != '\n') {
                        line.write(b);
                        continue;
                    }
                    offset += line.size() + 1;
                    var record = jsonReader.readTree(line.toByteArray());
                    line.reset();
                    if (requestId.equals(record.path("request_id").asText())
                            && userId.equals(record.path("user_id").asText())) {
                        if (!(record.path("product_ids") instanceof ArrayNode ids)) {
                            throw new IOException("Ожидается массив в поле product_ids");
                        }
                        for (JsonNode id : ids) {
                            if (!id.isTextual() || id.textValue().isBlank()) {
                                throw new IOException("Поле product_ids должно содержать непустые строки");
                            }
                        }
                        return ids;
                    }
                }
            } catch (FileNotFoundException | NoSuchFileException e) {
                // Kafka Connect creates the file on first publication.
            }
            Thread.sleep(500);
        } while (System.nanoTime() - start < timeout.toNanos());
        throw new IOException("Истекло время ожидания рекомендаций для запроса " + requestId);
    }

    private void readObjects(Resource file, Consumer<JsonNode> handleRecord) throws IOException {
        try (var reader = new BufferedReader(new InputStreamReader(file.getInputStream(), StandardCharsets.UTF_8))) {
            int lineNumber = 0;
            String line;
            while ((line = reader.readLine()) != null) {
                lineNumber++;
                if (line.isBlank()) {
                    continue;
                }
                try {
                    JsonNode record = jsonReader.readTree(line);
                    if (!record.isObject()) {
                        throw new IllegalArgumentException("Ожидается JSON-объект");
                    }
                    handleRecord.accept(record);
                } catch (IOException | IllegalArgumentException e) {
                    throw new IOException("Ошибка в " + file.getDescription() + ", строка " + lineNumber, e);
                }
            }
        }
    }

    private static String requiredText(JsonNode record, String field) {
        JsonNode value = record.path(field);
        if (!value.isTextual() || value.textValue().isBlank()) {
            throw new IllegalArgumentException("Ожидается непустая строка в поле " + field);
        }
        return value.textValue();
    }
}
