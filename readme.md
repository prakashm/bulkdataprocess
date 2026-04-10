# Kafka Consumer Producer Project

## Author
**Prakash Mani**  
[prakashm.com](https://prakashm.com)

## Overview
This project demonstrates a unified Kafka Producer and Consumer application in Java, designed for high-throughput data processing and integration with MongoDB. The system is containerized using Docker and orchestrated with Docker Compose for easy local development and testing with 1 million messages.

## Architecture
- **Producer**: Generates and sends high-volume messages to a Kafka topic (`high_volume_data`).
- **Consumer**: Reads messages from Kafka and performs bulk inserts into MongoDB for efficient storage.
- **MongoDB**: Stores processed messages for further analytics or downstream processing.
- **Kafka **: Managed using Bitnami Docker images for local development.

```
+----------------+      +----------------+      +----------------+
|   Producer     | ---> |    Kafka       | ---> |   Consumer     |
| (Java, Docker) |      | (Docker)       |      | (Java, Docker) |
+----------------+      +----------------+      +----------------+
                                                |
                                                v
                                         +--------------+
                                         |   MongoDB    |
                                         +--------------+
```

## Features
- Unified Java application for both Producer and Consumer roles (controlled by `APP_ROLE` env variable)
- High-throughput Kafka producer with batch, compression, and async send
- Consumer with bulk MongoDB writes for performance
- Fully containerized with Docker and orchestrated with Docker Compose
- Easily scalable by adding more producer/consumer services in `docker-compose.yaml`

## Project Structure
```
Kafka_consumer_producer/
├── docker-compose.yaml
├── Dockerfile
├── readme.md
└── bulkdataprocessing/
    ├── pom.xml
    └── src/
        └── main/java/com/kafka/KafkaUnifiedApp.java
```

## Prerequisites
- Docker & Docker Compose
- Java 17 (for local development)
- Maven (for local builds)

## Quick Start (Docker Compose)
1. **Build and Start All Services:**
   ```sh
   docker-compose up --build
   ```
   This will start Zookeeper, Kafka, MongoDB, one Producer, and one Consumer.

2. **Scale Producers/Consumers:**
   Edit `docker-compose.yaml` to add more producer/consumer services as needed.

3. **View Logs:**
   ```sh
   docker-compose logs -f producer-1
   docker-compose logs -f consumer-1
   ```

## Configuration
- **APP_ROLE**: Set to `PRODUCER` or `CONSUMER` to control the app mode.
- **INSTANCE_ID**: Unique identifier for each instance (e.g., `Producer1`, `Consumer1`).
- **KAFKA_BOOTSTRAP_SERVERS**: Kafka broker address (e.g., `kafka:9092`).
- **MONGO_URI**: MongoDB connection string (required for consumers).

All configuration is managed via environment variables in `docker-compose.yaml`.

## Building and Running Locally (Without Docker)
1. **Build the JAR:**
   ```sh
   cd bulkdataprocessing
   mvn clean package
   ```
2. **Run as Producer:**
   ```sh
   APP_ROLE=PRODUCER INSTANCE_ID=Producer1 KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
   java -jar target/bulkdataprocessing-1.0-SNAPSHOT.jar
   ```
3. **Run as Consumer:**
   ```sh
   APP_ROLE=CONSUMER INSTANCE_ID=Consumer1 KAFKA_BOOTSTRAP_SERVERS=localhost:9092 MONGO_URI=mongodb://localhost:27017 \
   java -jar target/bulkdataprocessing-1.0-SNAPSHOT.jar
   ```

## Main Class
- `com.kafka.KafkaUnifiedApp` (entry point for both producer and consumer)

## Dependencies
- [Apache Kafka Clients](https://mvnrepository.com/artifact/org.apache.kafka/kafka-clients)
- [MongoDB Java Driver](https://mvnrepository.com/artifact/org.mongodb/mongodb-driver-sync)
- [Lombok](https://projectlombok.org/) (provided scope)

## Extending the Project
- Add more producer/consumer services in `docker-compose.yaml` for horizontal scaling.
- Modify `KafkaUnifiedApp.java` to change message schema or processing logic.

## License
MIT License
