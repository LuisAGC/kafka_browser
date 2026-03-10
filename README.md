# Kafka Browser

A simple web-based Kafka topic browser with support for Avro-serialized records.

## Features

- **Topic Listing**: View all available topics in your Kafka cluster.
- **Topic Search**: Client-side filtering to quickly find specific topics.
- **Record Browsing**: View the latest records from a topic.
- **Pagination**: Navigate backwards through older records.
- **Configurable Limits**: Set a maximum fetch limit to ensure performance.
- **Avro Support**: Automatically deserializes Avro records using Confluent Schema Registry.
- **Detailed View**: See full record details including keys, values, partitions, offsets, and timestamps.

## Prerequisites

- **Java 17** or higher.
- **Docker** and **Docker Compose** (for running Kafka and Schema Registry).

## Getting Started

### 1. Start Infrastructure
Use Docker Compose to start Zookeeper, Kafka, and Schema Registry:
```bash
docker compose up -d
```

### 2. Run the Application
Start the Spring Boot application:
```bash
./gradlew bootRun
```
The application will be available at `http://localhost:8080`.

### 3. (Optional) Populate Test Data
You can use the included test producer to publish some sample Avro records:
```bash
./gradlew runTestAvroProducer
```

## Configuration

Core settings are in `src/main/resources/application.yaml`:
- `spring.kafka.bootstrap-servers`: Kafka broker address (default: `localhost:9092`).
- `spring.kafka.properties.schema.registry.url`: Schema Registry address (default: `http://localhost:8081`).
- `spring.browser.max-fetch-limit`: Maximum records allowed per fetch (default: `100`).

## For AI Agents (Instructions)

This project uses Spring Boot with Thymeleaf and Bootstrap. Key architectural points:
- `KafkaBrowserService`: Contains the core logic for interacting with Kafka using `ConsumerFactory` and `AdminClient`.
- `KafkaBrowserController`: Manages web routing and pagination logic.
- `KafkaAvroDeserializer`: Configured as the value deserializer for Avro support.
- Pagination is implemented by tracking offsets per partition (`before` parameter).
- When modifying the UI, look into `src/main/resources/templates/`.

### Development Notes
- Avoid heavy polls. The service uses a 2-second timeout for Kafka polls.
- Ensure `max-fetch-limit` is respected in both frontend and backend.
- Avro records are converted to their string (JSON-like) representation for display.
