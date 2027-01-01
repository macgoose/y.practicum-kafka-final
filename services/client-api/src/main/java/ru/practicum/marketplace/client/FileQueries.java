package ru.practicum.marketplace.client;

import java.io.BufferedReader;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.NoSuchFileException;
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

    FileQueries(ObjectMapper objectMapper, @Value("${client.products-file}") Resource productsFile,
                @Value("${client.recommendations-file}") Resource recommendationsFile) {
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
        readObjects(productsFile, product -> {
            String name = requiredText(product, "name");
            if (name.toLowerCase(Locale.ROOT).contains(normalizedQuery)) {
                matches.add(product);
            }
        });
        return matches;
    }

    ArrayNode findRecommendations(String userId) throws IOException {
        ArrayNode latest = objectMapper.createArrayNode();
        try {
            readObjects(recommendationsFile, record -> {
                if (!userId.equals(requiredText(record, "user_id"))) {
                    return;
                }
                if (!(record.path("product_ids") instanceof ArrayNode ids)) {
                    throw new IllegalArgumentException("Ожидается массив в поле product_ids");
                }
                for (JsonNode id : ids) {
                    if (!id.isTextual() || id.textValue().isBlank()) {
                        throw new IllegalArgumentException("Поле product_ids должно содержать непустые строки");
                    }
                }
                latest.removeAll().addAll(ids);
            });
        } catch (FileNotFoundException | NoSuchFileException e) {
            // Kafka Connect creates the export when it starts writing recommendations.
            return objectMapper.createArrayNode();
        }
        return latest;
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
