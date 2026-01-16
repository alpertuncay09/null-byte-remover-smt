package com.alpertuncay.connect;

import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.ConnectRecord;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.transforms.Transformation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class NullByteRemover<R extends ConnectRecord<R>> implements Transformation<R> {

    private static final Logger log = LoggerFactory.getLogger(NullByteRemover.class);
    private static final String NULL_BYTE_REGEX = "\\u0000";

    @Override
    public R apply(R record) {
        if (record == null || record.value() == null) {
            return record;
        }

        Object value = record.value();

        if (value instanceof Struct) {
            Struct updatedStruct = cleanStruct((Struct) value);
            return record.newRecord(
                record.topic(),
                record.kafkaPartition(),
                record.keySchema(),
                record.key(),
                record.valueSchema(),   // <-- schema değişmiyor
                updatedStruct,
                record.timestamp()
            );
        }

        if (value instanceof Map) {
            Map<String, Object> cleaned = cleanMap((Map<String, Object>) value);
            return record.newRecord(
                record.topic(),
                record.kafkaPartition(),
                record.keySchema(),
                record.key(),
                record.valueSchema(),
                cleaned,
                record.timestamp()
            );
        }

        return record;
    }

    private Struct cleanStruct(Struct struct) {
        Schema schema = struct.schema();
        Struct updated = new Struct(schema);  // <-- schema yeniden yapılmıyor

        for (Field field : schema.fields()) {
            Object originalValue = struct.get(field);

            if (originalValue instanceof String) {
                updated.put(field, removeNullBytes((String) originalValue));
            } else if (originalValue instanceof Struct) {
                updated.put(field, cleanStruct((Struct) originalValue));
            } else if (originalValue instanceof Map) {
                updated.put(field, cleanMap((Map<String, Object>) originalValue));
            } else {
                updated.put(field, originalValue);
            }
        }

        return updated;
    }

    private Map<String, Object> cleanMap(Map<String, Object> map) {
        Map<String, Object> cleaned = new HashMap<>();

        for (Map.Entry<String, Object> entry : map.entrySet()) {
            Object v = entry.getValue();

            if (v instanceof String) {
                cleaned.put(entry.getKey(), removeNullBytes((String) v));
            } else if (v instanceof Map) {
                cleaned.put(entry.getKey(), cleanMap((Map<String, Object>) v));
            } else if (v instanceof Struct) {
                cleaned.put(entry.getKey(), cleanStruct((Struct) v));
            } else {
                cleaned.put(entry.getKey(), v);
            }
        }

        return cleaned;
    }

    private String removeNullBytes(String input) {
        if (input == null) return null;
        if (!input.contains("\u0000")) return input;
        return input.replaceAll(NULL_BYTE_REGEX, "");
    }

    @Override
    public ConfigDef config() {
        return new ConfigDef();
    }

    @Override
    public void close() {}

    @Override
    public void configure(Map<String, ?> configs) {}
}
