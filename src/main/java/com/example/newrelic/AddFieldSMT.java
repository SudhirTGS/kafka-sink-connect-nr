package com.example.newrelic;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.ConnectRecord;
import org.apache.kafka.connect.transforms.Transformation;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;

import java.util.Map;
import java.util.HashMap;

public class AddFieldSMT<R extends ConnectRecord<R>> implements Transformation<R> {

    public static final String FIELD_NAME = "send_from_kafkaconnect";
    public static final String FIELD_VALUE = "true";

    @Override
    public R apply(R record) {
        if (record.value() == null) {
            return record;
        }

        Object value = record.value();

        if (value instanceof Map) {
            // Handle Schemaless JSON (Map)
            Map<String, Object> newMap = new HashMap<>((Map<String, Object>) value);
            newMap.put(FIELD_NAME, FIELD_VALUE);
            return record.newRecord(
                    record.topic(),
                    record.kafkaPartition(),
                    record.keySchema(),
                    record.key(),
                    record.valueSchema(),
                    newMap,
                    record.timestamp()
            );
        } else if (value instanceof Struct) {
            // Handle Schema-based Struct (Not fully implemented for dynamic schema modification in this simple example, 
            // but usually requires rebuilding the Schema).
            // For this specific request "incoming json payload", Map handling is primary.
            // To properly support Struct, we would need to create a new SchemaBuilder, copy fields, add new field, and build new Struct.
            return record; 
        }

        return record;
    }

    @Override
    public ConfigDef config() {
        return new ConfigDef();
    }

    @Override
    public void close() {
        // No resources to close
    }

    @Override
    public void configure(Map<String, ?> configs) {
        // No configuration needed for this hardcoded SMT
    }
}