package ru.practicum.marketplace.shop;

import java.io.IOException;
import java.io.InputStream;
import java.util.concurrent.ExecutionException;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.schemaregistry.json.JsonSchemaUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.core.io.Resource;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
class ProductPublisher implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(ProductPublisher.class);

    private final ObjectMapper objectMapper;
    private final KafkaTemplate<String, JsonNode> kafkaTemplate;
    private final Resource productsFile;
    private final String topic;
    private final String registryUrl;
    private final int schemaVersion;

    ProductPublisher(ObjectMapper objectMapper, KafkaTemplate<String, JsonNode> kafkaTemplate,
                     @Value("${shop.products-file}") Resource productsFile,
                     @Value("${shop.topic}") String topic,
                     @Value("${spring.kafka.producer.properties.schema.registry.url}") String registryUrl,
                     @Value("${shop.schema-version}") int schemaVersion) {
        this.objectMapper = objectMapper;
        this.kafkaTemplate = kafkaTemplate;
        this.productsFile = productsFile;
        this.topic = topic;
        this.registryUrl = registryUrl;
        this.schemaVersion = schemaVersion;
    }

    @Override
    public void run(String... args) throws IOException, InterruptedException {
        JsonNode products = readProducts();
        if (products.isEmpty()) {
            log.info("В {} нет товаров для отправки", productsFile.getDescription());
            return;
        }

        JsonNode schema = loadSchema();
        for (JsonNode product : products) {
            String productId = product.get("product_id").textValue();
            try {
                kafkaTemplate.send(topic, productId, JsonSchemaUtils.envelope(schema, product)).get();
            } catch (ExecutionException | RuntimeException e) {
                throw new IllegalStateException("Не удалось отправить товар " + productId + " в топик " + topic, e);
            }
        }
        log.info("Топик {} подтвердил приём {} товаров из {}", topic, products.size(), productsFile.getDescription());
    }

    private JsonNode loadSchema() throws IOException {
        String subject = topic + "-value";
        try (var registry = new CachedSchemaRegistryClient(registryUrl, 1)) {
            return objectMapper.readTree(registry.getSchemaMetadata(subject, schemaVersion).getSchema());
        } catch (IOException | RestClientException e) {
            throw new IOException("Не удалось загрузить схему " + subject + " версии " + schemaVersion, e);
        }
    }

    private JsonNode readProducts() throws IOException {
        JsonNode products;
        try (InputStream input = productsFile.getInputStream()) {
            products = objectMapper.reader()
                    .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .with(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .readTree(input);
        } catch (IOException e) {
            throw new IOException("Не удалось прочитать JSON из " + productsFile.getDescription(), e);
        }

        if (!products.isArray()) {
            throw new IllegalArgumentException("Ожидается JSON-массив товаров в " + productsFile.getDescription());
        }
        for (int i = 0; i < products.size(); i++) {
            JsonNode product = products.get(i);
            JsonNode productId = product.path("product_id");
            if (!product.isObject() || !productId.isTextual() || productId.textValue().isBlank()) {
                throw new IllegalArgumentException("У товара №" + (i + 1) + " отсутствует непустой строковый product_id");
            }
        }
        return products;
    }
}
