package com.example.newrelic;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.ConfigDef.Importance;

import java.util.Map;

public class NewRelicSinkConnectorConfig extends AbstractConfig {

    public static final String NEW_RELIC_API_URL = "newrelic.api.url";
    private static final String NEW_RELIC_API_URL_DOC = "The New Relic API Endpoint URL (e.g., Log API).";

    public static final String NEW_RELIC_API_KEY = "newrelic.api.key";
    private static final String NEW_RELIC_API_KEY_DOC = "The New Relic Insert API Key.";

    public NewRelicSinkConnectorConfig(Map<String, String> originals) {
        super(config(), originals);
    }

    public static ConfigDef config() {
        return new ConfigDef()
                .define(NEW_RELIC_API_URL, Type.STRING, Importance.HIGH, NEW_RELIC_API_URL_DOC)
                .define(NEW_RELIC_API_KEY, Type.PASSWORD, Importance.HIGH, NEW_RELIC_API_KEY_DOC);
    }
}