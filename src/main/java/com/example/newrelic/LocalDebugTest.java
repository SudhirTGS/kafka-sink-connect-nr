package com.example.newrelic;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.sink.SinkRecord;

import java.util.HashMap;
import java.util.Map;

/**
 * Local test class to debug the SMT transformation
 * Run this to test your connector without Kafka
 */
public class LocalDebugTest {

    public static void main(String[] args) {
        System.out.println("=== Testing AddFieldSMT Locally ===\n");

        // Create test data (simulating incoming Kafka message)
        Map<String, Object> testData = new HashMap<>();
        testData.put("employee_id", "123");
        testData.put("name", "John Doe");
        testData.put("department", "Engineering");
        testData.put("action", "update");

        System.out.println("Original Message:");
        System.out.println(testData);
        System.out.println();

        // Create a SinkRecord (simulating what Kafka Connect passes to SMT)
        SinkRecord originalRecord = new SinkRecord(
                "empbiodataupdates",  // topic
                0,                    // partition
                Schema.STRING_SCHEMA, // key schema
                "test-key",          // key
                null,                // value schema (null for schemaless JSON)
                testData,            // value
                0L                   // offset
        );

        // Apply the SMT
        AddFieldSMT<SinkRecord> smt = new AddFieldSMT<>();
        smt.configure(new HashMap<>());

        System.out.println("Applying SMT transformation...");
        SinkRecord transformedRecord = smt.apply(originalRecord);

        // Print transformed data
        System.out.println("\nTransformed Message:");
        if (transformedRecord.value() instanceof Map) {
            @SuppressWarnings("unchecked")
            Map<String, Object> transformedData = (Map<String, Object>) transformedRecord.value();
            System.out.println(transformedData);
            
            // Verify the field was added
            if (transformedData.containsKey("send_from_kafkaconnect")) {
                System.out.println("\n✅ SUCCESS: Field 'send_from_kafkaconnect' was added!");
                System.out.println("   Value: " + transformedData.get("send_from_kafkaconnect"));
            } else {
                System.out.println("\n❌ ERROR: Field was not added!");
            }
        }

        smt.close();
        
        System.out.println("\n=== Test Complete ===");
    }
}