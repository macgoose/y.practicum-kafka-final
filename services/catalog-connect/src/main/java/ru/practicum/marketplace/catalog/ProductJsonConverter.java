package ru.practicum.marketplace.catalog;

import java.util.HashMap;
import java.util.Map;

import com.fasterxml.jackson.databind.JsonNode;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializer;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.storage.Converter;

public final class ProductJsonConverter implements Converter {
    private static final ConfigDef CONFIG = new ConfigDef().define(
            "schema.registry.url", ConfigDef.Type.LIST, ConfigDef.Importance.HIGH, "Schema Registry URLs");
    private final KafkaJsonSchemaDeserializer<JsonNode> decoder = new KafkaJsonSchemaDeserializer<>();

    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
        var decoderConfig = new HashMap<String, Object>(configs);
        decoderConfig.put("json.value.type", JsonNode.class.getName());
        decoder.configure(decoderConfig, false);
    }

    @Override
    public SchemaAndValue toConnectData(String topic, byte[] value) {
        JsonNode product = decoder.deserialize(topic, value);
        if (product == null || !product.isObject()) {
            throw new DataException("Expected a JSON product object in " + topic);
        }
        return new SchemaAndValue(Schema.STRING_SCHEMA, product.toString());
    }

    @Override
    public byte[] fromConnectData(String topic, Schema schema, Object value) {
        throw new UnsupportedOperationException("ProductJsonConverter is a sink converter");
    }

    @Override
    public ConfigDef config() {
        return CONFIG;
    }

    @Override
    public void close() {
        decoder.close();
    }
}
