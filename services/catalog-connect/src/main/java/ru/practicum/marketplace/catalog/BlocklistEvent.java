package ru.practicum.marketplace.catalog;

import java.util.Map;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.transforms.Transformation;

public final class BlocklistEvent implements Transformation<SinkRecord> {
    @Override
    public SinkRecord apply(SinkRecord record) {
        var event = JsonNodeFactory.instance.objectNode()
                .put("product_id", (String) record.key())
                .put("blocked", record.value() != null);
        return record.newRecord(record.topic(), record.kafkaPartition(), record.keySchema(), record.key(),
                Schema.STRING_SCHEMA, event.toString(), record.timestamp());
    }

    @Override
    public ConfigDef config() {
        return new ConfigDef();
    }

    @Override
    public void configure(Map<String, ?> configs) {}

    @Override
    public void close() {}
}
