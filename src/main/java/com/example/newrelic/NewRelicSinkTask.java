package com.example.newrelic;

import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.google.gson.Gson;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Collection;
import java.util.Map;

public class NewRelicSinkTask extends SinkTask {
    private static final Logger log = LoggerFactory.getLogger(NewRelicSinkTask.class);
    private String apiUrl;
    private String apiKey;
    private HttpClient client;
    private Gson gson;

    @Override
    public void start(Map<String, String> props) {
        NewRelicSinkConnectorConfig config = new NewRelicSinkConnectorConfig(props);
        apiUrl = config.getString(NewRelicSinkConnectorConfig.NEW_RELIC_API_URL);
        apiKey = config.getPassword(NewRelicSinkConnectorConfig.NEW_RELIC_API_KEY).value();
        client = HttpClient.newHttpClient();
        gson = new Gson();
    }

    @Override
    public void put(Collection<SinkRecord> records) {
        if (records.isEmpty()) return;

        for (SinkRecord record : records) {
            try {
                // Assuming the record value is a Map (from JSON) or a POJO that Gson can handle.
                // If SMT is used, the record.value() will already contain the added field.
                String jsonPayload = gson.toJson(record.value());

                HttpRequest request = HttpRequest.newBuilder()
                        .uri(URI.create(apiUrl))
                        .header("Content-Type", "application/json")
                        .header("Api-Key", apiKey)
                        .POST(HttpRequest.BodyPublishers.ofString(jsonPayload))
                        .build();

                HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
                
                if (response.statusCode() >= 200 && response.statusCode() < 300) {
                    log.debug("Successfully sent record to New Relic: {}", response.body());
                } else {
                    log.error("Failed to send record to New Relic. Status: {}, Body: {}", response.statusCode(), response.body());
                }
            } catch (Exception e) {
                log.error("Error sending record to New Relic", e);
            }
        }
    }

    @Override
    public void stop() {
        // Cleanup
    }

    @Override
    public String version() {
        return "1.0";
    }
}