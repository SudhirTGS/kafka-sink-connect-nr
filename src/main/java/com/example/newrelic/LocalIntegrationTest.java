package com.example.newrelic;

import com.google.gson.Gson;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.sink.SinkRecord;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.*;

/**
 * Integration test to simulate the full flow:
 * 1. Receive message from Kafka
 * 2. Apply SMT transformation
 * 3. Send to New Relic
 */
public class LocalIntegrationTest {

    private static final String NEW_RELIC_API_URL = "https://log-api.newrelic.com/log/v1";
    private static final String NEW_RELIC_API_KEY = "4f209aa9bf056bceed54d8f482c09aefFFFFNRAL";

    public static void main(String[] args) {
        System.out.println("=== Full Integration Test ===\n");

        // Step 1: Create test message (simulating Kafka message)
        Map<String, Object> originalMessage = new HashMap<>();
        originalMessage.put("employee_id", "456");
        originalMessage.put("name", "Jane Smith");
        originalMessage.put("department", "Sales");
        originalMessage.put("action", "create");
        originalMessage.put("timestamp", new Date().toString());

        System.out.println("Step 1: Original Message from Kafka:");
        System.out.println(new Gson().toJson(originalMessage));
        System.out.println();

        // Step 2: Apply SMT
        SinkRecord record = new SinkRecord(
                "empbiodataupdates",
                0,
                Schema.STRING_SCHEMA,
                "test-key",
                null,
                originalMessage,
                0L
        );

        AddFieldSMT<SinkRecord> smt = new AddFieldSMT<>();
        smt.configure(new HashMap<>());
        SinkRecord transformedRecord = smt.apply(record);

        @SuppressWarnings("unchecked")
        Map<String, Object> transformedMessage = (Map<String, Object>) transformedRecord.value();
        System.out.println("Step 2: After SMT Transformation:");
        System.out.println(new Gson().toJson(transformedMessage));
        System.out.println();

        // Step 3: Send to New Relic
        System.out.println("Step 3: Sending to New Relic...");
        try {
            boolean success = sendToNewRelic(transformedMessage);
            if (success) {
                System.out.println("✅ SUCCESS: Message sent to New Relic!");
                System.out.println("\nVerify in New Relic:");
                System.out.println("1. Go to https://one.newrelic.com/logger");
                System.out.println("2. Search for: send_from_kafkaconnect:\"true\"");
                System.out.println("3. Look for employee_id: 456");
            } else {
                System.out.println("❌ ERROR: Failed to send message to New Relic");
            }
        } catch (Exception e) {
            System.err.println("❌ ERROR: " + e.getMessage());
            e.printStackTrace();
        }

        smt.close();
        System.out.println("\n=== Test Complete ===");
    }

    private static boolean sendToNewRelic(Map<String, Object> message) throws Exception {
        Gson gson = new Gson();
        String jsonPayload = gson.toJson(message);

        HttpClient client = HttpClient.newHttpClient();
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(NEW_RELIC_API_URL))
                .header("Content-Type", "application/json")
                .header("Api-Key", NEW_RELIC_API_KEY)
                .POST(HttpRequest.BodyPublishers.ofString(jsonPayload))
                .build();

        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());

        System.out.println("Response Status: " + response.statusCode());
        System.out.println("Response Body: " + response.body());

        return response.statusCode() >= 200 && response.statusCode() < 300;
    }
}