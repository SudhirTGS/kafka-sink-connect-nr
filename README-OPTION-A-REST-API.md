# Deploy NewRelic Kafka Sink Connector - REST API Method

Complete guide for deploying your custom Kafka Sink Connector to Docker-based Kafka Connect using the REST API.

---

## 📋 Table of Contents

- [Prerequisites](#prerequisites)
- [Architecture Overview](#architecture-overview)
- [Quick Start](#quick-start)
- [Detailed Steps](#detailed-steps)
- [Testing](#testing)
- [Management Commands](#management-commands)
- [Troubleshooting](#troubleshooting)
- [Sample Messages](#sample-messages)

---

## Prerequisites

✅ **Docker Environment:**
- Docker running with Kafka Connect container (`kafkadockerusingcluster-my-kafka-connect-1`)
- Kafka brokers running (`my-kafka-broker1`, `my-kafka-broker2`)
- Zookeeper running

✅ **Development Tools:**
- Java 11+
- Maven 3.6+
- curl or PowerShell

✅ **Configuration:**
- New Relic License Key
- Topic `empbiodataupdates` created

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────┐
│                    Docker Compose Stack                     │
│                                                              │
│  ┌──────────────┐    ┌──────────────┐    ┌──────────────┐ │
│  │   Producer   │───▶│ Kafka Broker │───▶│Kafka Connect │ │
│  │   (your app) │    │ localhost:   │    │ REST API:    │ │
│  └──────────────┘    │ 9092, 9093   │    │ 8083         │ │
│                      └──────────────┘    └──────┬────────┘ │
│                                                  │           │
│                                           ┌──────▼────────┐ │
│                                           │  Your JAR +   │ │
│                                           │  SMT Plugin   │ │
│                                           └──────┬────────┘ │
└──────────────────────────────────────────────────┼──────────┘
                                                   │
                                                   ▼
                                          ┌─────────────────┐
                                          │  New Relic API  │
                                          └─────────────────┘
```

---

## Quick Start

### 1️⃣ Build the Connector

```bash
cd D:\Backup\Backup-L490\OriginalData\Softwares\VSC-workspace\GH-Copilot-Learning\repo\kafka-sink-connect-nr
mvn clean package
```

### 2️⃣ Deploy to Docker Container

```bash
# Find your Kafka Connect container
docker ps --format "{{.Names}}" | grep kafka-connect

# Create plugin directory
docker exec -it my-kafka-connect mkdir -p /usr/share/confluent-hub-components/newrelic-connector

# Copy JAR
docker cp target\newrelic-kafka-connector-1.0-SNAPSHOT-jar-with-dependencies.jar my-kafka-connect:/usr/share/confluent-hub-components/newrelic-connector/

# Restart to load plugin
docker restart kafkadockerusingcluster-my-kafka-connect-1
```

### 3️⃣ Deploy Connector via REST API

```bash
# Wait 30 seconds for Kafka Connect to start

# Verify REST API is ready
curl http://localhost:8083/

# Deploy connector
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @connector-config.json
```

### 4️⃣ Verify Deployment

```bash
# Check connector status
curl http://localhost:8083/connectors/newrelic-sink-connector/status

# Expected output: "state": "RUNNING"
```

### 5️⃣ Test with Sample Message

```bash
# Enter broker container
docker exec -it kafkadockerusingcluster-my-kafka-broker1-1 /bin/bash

# Produce test message
echo '{"employee_id":"123","name":"John Doe","department":"Engineering","action":"test"}' | \
kafka-console-producer --bootstrap-server localhost:9092 --topic empbiodataupdates
```

### 6️⃣ Verify in New Relic

Go to: **https://one.newrelic.com/logger**  
Search: `send_from_kafkaconnect:"true" AND employee_id:"123"`

---

## Detailed Steps

### Step 1: Build the Connector JAR

```bash
# Navigate to project directory
cd D:\Backup\Backup-L490\OriginalData\Softwares\VSC-workspace\GH-Copilot-Learning\repo\kafka-sink-connect-nr

# Clean and build
mvn clean package

# Verify JAR is created
dir target\newrelic-kafka-connector-1.0-SNAPSHOT-jar-with-dependencies.jar
```

**Expected Output:**
```
Building jar: .../target/newrelic-kafka-connector-1.0-SNAPSHOT-jar-with-dependencies.jar
[INFO] BUILD SUCCESS
```

---

### Step 2: Identify Kafka Connect Container

```bash
# List containers
docker ps --filter "name=kafka-connect"

# Get exact container name
docker ps --format "{{.Names}}" | grep kafka-connect
```

**Expected Container Name:**
- `kafkadockerusingcluster-my-kafka-connect-1` ✅
- Or: `kafkadockerusingcluster_my-kafka-connect_1`

---

### Step 3: Copy JAR to Container

```bash
# Create plugin directory in container
docker exec -it kafkadockerusingcluster-my-kafka-connect-1 mkdir -p /usr/share/confluent-hub-components/newrelic-connector

# Copy JAR to container
docker cp target\newrelic-kafka-connector-1.0-SNAPSHOT-jar-with-dependencies.jar kafkadockerusingcluster-my-kafka-connect-1:/usr/share/confluent-hub-components/newrelic-connector/

# Verify JAR is copied
docker exec -it kafkadockerusingcluster-my-kafka-connect-1 ls -lh /usr/share/confluent-hub-components/newrelic-connector/
```

**Expected Output:**
```
-rw-r--r-- 1 root root 15M Dec 4 16:00 newrelic-kafka-connector-1.0-SNAPSHOT-jar-with-dependencies.jar
```

---

### Step 4: Restart Kafka Connect

```bash
# Restart container to load new plugin
docker restart kafkadockerusingcluster-my-kafka-connect-1

# Wait for it to fully start (30 seconds)
# Or watch logs
docker logs -f kafkadockerusingcluster-my-kafka-connect-1
```

**Look for in logs:**
```
INFO Scanning for plugin classes
INFO Loading plugin from: /usr/share/confluent-hub-components/newrelic-connector/...
INFO Registered loader: PluginClassLoader
```

---

### Step 5: Verify Plugin is Loaded

```bash
# Check REST API is ready
curl http://localhost:8083/

# Expected response
{"version":"7.3.0","commit":"...","kafka_cluster_id":"..."}

# List available connector plugins
curl http://localhost:8083/connector-plugins

# Look for your connector
curl http://localhost:8083/connector-plugins | grep NewRelicSinkConnector
```

**Expected Output:**
```json
{
  "class": "com.example.newrelic.NewRelicSinkConnector",
  "type": "sink",
  "version": "1.0"
}
```

---

### Step 6: Deploy Connector via REST API

Your `connector-config.json` file is ready:

```json
{
  "name": "newrelic-sink-connector",
  "config": {
    "connector.class": "com.example.newrelic.NewRelicSinkConnector",
    "tasks.max": "1",
    "topics": "empbiodataupdates",
    "newrelic.api.url": "https://log-api.newrelic.com/log/v1",
    "newrelic.api.key": "4f209aa9bf056bceed54d8f482c09aefFFFFNRAL",
    "key.converter": "org.apache.kafka.connect.storage.StringConverter",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": "false",
    "transforms": "addField",
    "transforms.addField.type": "com.example.newrelic.AddFieldSMT"
  }
}
```

**Deploy it:**

```bash
# Deploy connector
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @connector-config.json
```

**PowerShell version:**
```powershell
$config = Get-Content connector-config.json -Raw
Invoke-RestMethod -Uri "http://localhost:8083/connectors" -Method Post -Body $config -ContentType "application/json"
```

**Expected Success Response:**
```json
{
  "name": "newrelic-sink-connector",
  "config": {
    "connector.class": "com.example.newrelic.NewRelicSinkConnector",
    "tasks.max": "1",
    "topics": "empbiodataupdates",
    ...
  },
  "tasks": [],
  "type": "sink"
}
```

---

### Step 7: Verify Connector Status

```bash
# Check connector status
curl http://localhost:8083/connectors/newrelic-sink-connector/status
```

**Expected Output:**
```json
{
  "name": "newrelic-sink-connector",
  "connector": {
    "state": "RUNNING",              ← ✅ Should be RUNNING
    "worker_id": "kafka-connect:8083"
  },
  "tasks": [
    {
      "id": 0,
      "state": "RUNNING",            ← ✅ Task should be RUNNING
      "worker_id": "kafka-connect:8083"
    }
  ],
  "type": "sink"
}
```

**If state is FAILED:**
```bash
# Get detailed error
curl http://localhost:8083/connectors/newrelic-sink-connector/status | jq '.tasks[0].trace'

# Check logs
docker logs kafkadockerusingcluster-my-kafka-connect-1 | tail -50
```

---

## Testing

### Test 1: Produce Single Message

```bash
# Enter Kafka broker container
docker exec -it kafkadockerusingcluster-my-kafka-broker1-1 /bin/bash

# Produce message
echo '{"employee_id":"999","name":"Test User","department":"QA","action":"test"}' | \
kafka-console-producer --bootstrap-server localhost:9092 --topic empbiodataupdates

# Exit container
exit
```

### Test 2: Watch Kafka Connect Process Message

```bash
# View logs
docker logs -f kafkadockerusingcluster-my-kafka-connect-1

# Look for:
# "Applying transformation AddFieldSMT"
# "Successfully sent record to New Relic"
# "Response Status: 202"
```

### Test 3: Verify in New Relic

1. Open: **https://one.newrelic.com/logger**
2. Search query: `send_from_kafkaconnect:"true"`
3. Filter by: `employee_id:"999"`
4. Verify message has the added field: `"send_from_kafkaconnect": "true"`

---

## Management Commands

### List All Connectors

```bash
curl http://localhost:8083/connectors
```

### Get Connector Configuration

```bash
curl http://localhost:8083/connectors/newrelic-sink-connector/config
```

### Get Connector Status

```bash
curl http://localhost:8083/connectors/newrelic-sink-connector/status
```

### Pause Connector

```bash
curl -X PUT http://localhost:8083/connectors/newrelic-sink-connector/pause
```

### Resume Connector

```bash
curl -X PUT http://localhost:8083/connectors/newrelic-sink-connector/resume
```

### Restart Connector

```bash
curl -X POST http://localhost:8083/connectors/newrelic-sink-connector/restart
```

### Delete Connector

```bash
curl -X DELETE http://localhost:8083/connectors/newrelic-sink-connector
```

### Update Connector Configuration

```bash
# Edit connector-config.json

# Update connector
curl -X PUT http://localhost:8083/connectors/newrelic-sink-connector/config \
  -H "Content-Type: application/json" \
  -d @connector-config.json
```

---

## Troubleshooting

### Issue: "Connector plugin not found"

**Check if plugin is loaded:**
```bash
curl http://localhost:8083/connector-plugins | grep NewRelicSinkConnector
```

**If not found:**
```bash
# Check JAR location
docker exec -it kafkadockerusingcluster-my-kafka-connect-1 \
  ls -lh /usr/share/confluent-hub-components/newrelic-connector/

# Check plugin path
docker exec -it kafkadockerusingcluster-my-kafka-connect-1 env | grep PLUGIN

# Restart container
docker restart kafkadockerusingcluster-my-kafka-connect-1
```

---

### Issue: "Connection refused on port 8083"

**Check if port is exposed:**
```bash
docker ps | grep kafka-connect

# Look for: 0.0.0.0:8083->8083/tcp
```

**If not exposed, check docker-compose.yml:**
```yaml
services:
  my-kafka-connect:
    ports:
      - "8083:8083"  # ← This should exist
```

---

### Issue: Connector state is "FAILED"

**Get error details:**
```bash
curl http://localhost:8083/connectors/newrelic-sink-connector/status | jq '.tasks[0].trace'
```

**Common errors and solutions:**

**Error: `ClassNotFoundException`**
```bash
# Rebuild and redeploy JAR
mvn clean package
docker cp target\newrelic-kafka-connector-1.0-SNAPSHOT-jar-with-dependencies.jar kafkadockerusingcluster-my-kafka-connect-1:/usr/share/confluent-hub-components/newrelic-connector/
docker restart kafkadockerusingcluster-my-kafka-connect-1
```

**Error: `Topic empbiodataupdates not found`**
```bash
# Create topic
docker exec -it kafkadockerusingcluster-my-kafka-broker1-1 \
kafka-topics --create --bootstrap-server localhost:9092 \
  --topic empbiodataupdates --partitions 3 --replication-factor 1
```

**Error: `Connection to broker failed`**
```bash
# Check if brokers are running
docker ps | grep kafka-broker

# Test broker connection
docker exec -it kafkadockerusingcluster-my-kafka-broker1-1 \
kafka-topics --list --bootstrap-server localhost:9092
```

---

### Issue: Messages not appearing in New Relic

**Check connector is consuming:**
```bash
# View connector lag
docker exec -it kafkadockerusingcluster-my-kafka-broker1-1 \
kafka-consumer-groups --bootstrap-server localhost:9092 \
  --describe --group connect-newrelic-sink-connector
```

**Test New Relic API directly:**
```bash
curl -X POST https://log-api.newrelic.com/log/v1 \
  -H 'Content-Type: application/json' \
  -H 'Api-Key: 4f209aa9bf056bceed54d8f482c09aefFFFFNRAL' \
  -d '[{"test":"message","send_from_kafkaconnect":"true"}]'

# Should return: {"requestId":"..."}
```

---

## Sample Messages

### Basic Employee Message

```bash
echo '{"employee_id":"123","name":"John Doe","department":"Engineering","action":"update"}' | \
kafka-console-producer --bootstrap-server localhost:9092 --topic empbiodataupdates
```

### Message with Timestamp

```bash
echo '{"employee_id":"456","name":"Jane Smith","department":"Sales","action":"create","timestamp":"2024-12-04T16:30:00Z"}' | \
kafka-console-producer --bootstrap-server localhost:9092 --topic empbiodataupdates
```

### Complete Message with All Fields

```bash
echo '{"employee_id":"789","name":"Bob Wilson","department":"IT","action":"update","salary":95000,"location":"New York","hire_date":"2023-01-15","email":"bob.wilson@company.com"}' | \
kafka-console-producer --bootstrap-server localhost:9092 --topic empbiodataupdates
```

### Batch Messages Script

Create `test-messages.sh`:

```bash
#!/bin/bash

CONTAINER="kafkadockerusingcluster-my-kafka-broker1-1"

echo "Sending test messages..."

docker exec -i $CONTAINER kafka-console-producer --bootstrap-server localhost:9092 --topic empbiodataupdates << EOF
{"employee_id":"1001","name":"Alice Johnson","department":"Engineering","action":"create"}
{"employee_id":"1002","name":"Michael Chen","department":"Sales","action":"update"}
{"employee_id":"1003","name":"Emily Rodriguez","department":"HR","action":"update","timestamp":"2024-12-04T16:45:00Z"}
{"employee_id":"1004","name":"David Kim","department":"IT","action":"create","salary":85000}
{"employee_id":"1005","name":"Lisa Anderson","department":"Finance","action":"delete"}
EOF

echo "✅ All messages sent!"
```

Run it:
```bash
chmod +x test-messages.sh
./test-messages.sh
```

---

## Configuration Reference

### connector-config.json Parameters

| Parameter | Description | Required | Example |
|-----------|-------------|----------|---------|
| `name` | Connector instance name | Yes | `newrelic-sink-connector` |
| `connector.class` | Your connector class | Yes | `com.example.newrelic.NewRelicSinkConnector` |
| `tasks.max` | Number of parallel tasks | Yes | `1` |
| `topics` | Kafka topics to consume | Yes | `empbiodataupdates` |
| `newrelic.api.url` | New Relic API endpoint | Yes | `https://log-api.newrelic.com/log/v1` |
| `newrelic.api.key` | New Relic License Key | Yes | `your-license-key` |
| `key.converter` | Key serialization format | Yes | `StringConverter` |
| `value.converter` | Value serialization format | Yes | `JsonConverter` |
| `value.converter.schemas.enable` | Enable/disable schemas | Yes | `false` |
| `transforms` | List of transformations | Yes | `addField` |
| `transforms.addField.type` | SMT class | Yes | `com.example.newrelic.AddFieldSMT` |

---

## Update Workflow

When you make code changes:

```bash
# 1. Rebuild JAR
mvn clean package

# 2. Delete existing connector
curl -X DELETE http://localhost:8083/connectors/newrelic-sink-connector

# 3. Copy new JAR
docker cp target\newrelic-kafka-connector-1.0-SNAPSHOT-jar-with-dependencies.jar kafkadockerusingcluster-my-kafka-connect-1:/usr/share/confluent-hub-components/newrelic-connector/

# 4. Restart Kafka Connect
docker restart kafkadockerusingcluster-my-kafka-connect-1

# Wait 30 seconds

# 5. Redeploy connector
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @connector-config.json
```

---

## Success Checklist

- [ ] JAR built successfully: `mvn clean package`
- [ ] JAR copied to container: `/usr/share/confluent-hub-components/newrelic-connector/`
- [ ] Kafka Connect restarted
- [ ] Plugin loaded: `curl http://localhost:8083/connector-plugins | grep NewRelic`
- [ ] Connector deployed: `curl -X POST http://localhost:8083/connectors ...`
- [ ] Connector status RUNNING: `curl .../status`
- [ ] Test message produced
- [ ] Message appears in Kafka Connect logs
- [ ] Message appears in New Relic with `send_from_kafkaconnect: true`

---

## Production Checklist

Before moving to production:

- [ ] Test with various message formats
- [ ] Test error scenarios (network failures, invalid JSON)
- [ ] Monitor connector lag and throughput
- [ ] Set up alerting for connector failures
- [ ] Document New Relic query patterns
- [ ] Plan for connector updates/rollbacks
- [ ] Configure proper logging levels
- [ ] Set appropriate `tasks.max` for throughput

---

## Support

**Project:** NewRelic Kafka Sink Connector  
**Method:** REST API Deployment to Docker Kafka Connect  
**Contact:** See project documentation

---

**✅ You're all set! Your connector is ready to process messages from Kafka to New Relic!** 🚀

## status of custom connector
http://localhost:8083/connectors/newrelic-sink-connector/status

## upload and deploy
Upload JAR + Deploy Config = Working Connector
(Install)     (Configure)     (Running)
