# NewRelic Kafka Sink Connector

A custom Kafka Sink Connector for sending data from Kafka to New Relic with built-in Single Message Transform (SMT) for field transformation.

## Features

- **Custom Kafka Sink Connector**: Sends messages from Kafka topics to New Relic
- **Built-in SMT**: Automatically adds `"send_from_kafkaconnect": "true"` to each JSON payload
- **Local & AWS MSK Compatible**: Works with local Kafka clusters and AWS MSK Connect
- **JSON Support**: Handles schemaless JSON messages

## Project Structure

```
kafka-sink-connect-nr/
├── pom.xml
├── connector-config.json
├── README.md
└── src/main/java/com/example/newrelic/
    ├── NewRelicSinkConnector.java
    ├── NewRelicSinkConnectorConfig.java
    ├── NewRelicSinkTask.java
    └── AddFieldSMT.java
```

## Prerequisites

- Java 11 or higher
- Maven 3.6+
- Kafka cluster running (local: `localhost:9092,localhost:9093`)
- New Relic account with License Key

## Building the Project

1. Navigate to the project directory:
```bash
cd kafka-sink-connect-nr
```

2. Build the project with Maven:
```bash
mvn clean package
```

3. The output JAR will be located at:
```
target/newrelic-kafka-connector-1.0-SNAPSHOT-jar-with-dependencies.jar
```

## Local Testing

Test the connector with your local Kafka cluster:

### Quick Test

1. **Set KAFKA_HOME environment variable**:
```bash
export KAFKA_HOME=/path/to/kafka_2.13-3.4.0
```

2. **Update configuration files**:
   - Edit `config/newrelic-sink.properties`:
     - Verify `topics` is set to `empbiodataupdates`
     - Set `newrelic.api.key` to your New Relic License Key

3. **Run the test script**:
```bash
chmod +x test-connector.sh
./test-connector.sh
```

4. **Send test messages** (in another terminal):
```bash
echo '{"employee_id":"123","name":"John Doe","department":"Engineering","action":"update"}' | \
$KAFKA_HOME/bin/kafka-console-producer.sh \
    --bootstrap-server localhost:9092 \
    --topic empbiodataupdates
```

5. **Verify in New Relic**: Check that messages appear with `"send_from_kafkaconnect": "true"`

📖 **Detailed testing guide**: See [TESTING.md](TESTING.md) for complete instructions including troubleshooting and debugging.

## Deployment to AWS MSK Connect

### Step 1: Create Custom Plugin

1. Upload the JAR file to an S3 bucket:
```bash
aws s3 cp target/newrelic-kafka-connector-1.0-SNAPSHOT-jar-with-dependencies.jar s3://your-bucket/plugins/
```

2. Create a custom plugin in AWS MSK Connect:
```bash
aws kafkaconnect create-custom-plugin \
    --custom-plugin-name newrelic-sink-plugin \
    --content-type ZIP \
    --location s3Location={bucketArn=arn:aws:s3:::your-bucket,fileKey=plugins/newrelic-kafka-connector-1.0-SNAPSHOT-jar-with-dependencies.jar}
```

### Step 2: Create Connector

1. Update `connector-config.json` with your specific values:
   - `topics`: Your Kafka topic name
   - `newrelic.api.url`: New Relic API endpoint (Log API: `https://log-api.newrelic.com/log/v1`)
   - `newrelic.api.key`: Your New Relic License Key

2. Create the connector using AWS Console or CLI:
```bash
aws kafkaconnect create-connector \
    --connector-name newrelic-sink-connector \
    --kafka-cluster "bootstrapServers=b-1.devmskcrashcourseclus.r2qv5o.c21.kafka.us-east-1.amazonaws.com:9092,b-2.devmskcrashcourseclus.r2qv5o.c21.kafka.us-east-1.amazonaws.com:9092,b-3.devmskcrashcourseclus.r2qv5o.c21.kafka.us-east-1.amazonaws.com:9092" \
    --plugins customPlugin={customPluginArn=<plugin-arn>,revision=1} \
    --connector-configuration file://connector-config.json \
    --capacity provisionedCapacity={mcuCount=2,workerCount=1} \
    --kafka-connect-version 2.7.1
```

### Step 3: Network Configuration

Ensure your MSK Connect worker has:
- **VPC Configuration**: Same VPC as your MSK cluster
- **Security Groups**: Allow outbound HTTPS (443) to reach New Relic API
- **NAT Gateway/Internet Gateway**: For internet access to New Relic endpoints

## Configuration Parameters

| Parameter | Description | Required | Default |
|-----------|-------------|----------|---------|
| `connector.class` | Connector class name | Yes | `com.example.newrelic.NewRelicSinkConnector` |
| `tasks.max` | Maximum number of tasks | Yes | `1` |
| `topics` | Kafka topics to consume | Yes | `empbiodataupdates` |
| `newrelic.api.url` | New Relic API endpoint | Yes | - |
| `newrelic.api.key` | New Relic License Key | Yes | - |
| `transforms` | SMT configuration | Yes | `addField` |
| `transforms.addField.type` | SMT class | Yes | `com.example.newrelic.AddFieldSMT` |

## Kafka Cluster Information

**Local Bootstrap Servers:**
```
localhost:9092
localhost:9093
```

**Topic:**
```
empbiodataupdates
```

## How It Works

1. **Connector**: Consumes messages from `empbiodataupdates` topic on local Kafka cluster (`localhost:9092,localhost:9093`)
2. **SMT**: Adds `"send_from_kafkaconnect": "true"` to each JSON message
3. **Task**: Sends transformed messages to New Relic via HTTP POST

### Example Transformation

**Input Message:**
```json
{
  "user_id": "123",
  "action": "login",
  "timestamp": "2024-01-01T10:00:00Z"
}
```

**Output Message (sent to New Relic):**
```json
{
  "user_id": "123",
  "action": "login",
  "timestamp": "2024-01-01T10:00:00Z",
  "send_from_kafkaconnect": "true"
}
```

## Monitoring

Monitor your connector in AWS MSK Connect Console:
- Check connector status
- View logs in CloudWatch
- Monitor throughput and errors

## Troubleshooting

- **Connection Issues**: Verify local Kafka cluster is running on `localhost:9092` and `localhost:9093`
- **Topic Not Found**: Ensure topic `empbiodataupdates` exists in your Kafka cluster
- **Authentication Errors**: Validate New Relic API key
- **Message Format Issues**: Ensure messages are valid JSON
- **Performance**: Adjust `tasks.max` for higher throughput

## License

This project is provided as-is for custom Kafka Connect development.