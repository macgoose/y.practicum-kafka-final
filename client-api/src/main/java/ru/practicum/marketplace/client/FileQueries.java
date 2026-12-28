package ru.practicum.marketplace.client;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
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

    ArrayNode recommendations(String userId) throws IOException {
        ArrayNode result = objectMapper.createArrayNode();
        readObjects(recommendationsFile, record -> {
            String recordUserId = requiredText(record, "user_id");
            if (userId.equals(recordUserId)) {
                JsonNode productIds = record.path("product_ids");
                if (!(productIds instanceof ArrayNode ids)) {
                    throw new IllegalArgumentException("Поле product_ids должно быть массивом");
                }
                for (JsonNode productId : ids) {
                    if (!productId.isTextual() || productId.textValue().isBlank()) {
                        throw new IllegalArgumentException("Поле product_ids должно содержать непустые строки");
                    }
                }
                result.removeAll().addAll(ids);
            }
        });
        return result;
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
