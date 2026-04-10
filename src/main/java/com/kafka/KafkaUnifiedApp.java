package com.kafka;

import com.mongodb.client.*;
import com.mongodb.client.model.BulkWriteOptions;
import com.mongodb.client.model.InsertManyOptions;
import com.mongodb.client.model.UpdateOneModel;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.model.WriteModel;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.bson.Document;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

public class KafkaUnifiedApp {

    // Configuration from Environment Variables
    private static final String BOOTSTRAP_SERVERS = System.getenv("KAFKA_BOOTSTRAP_SERVERS");
    private static final String MONGO_URI = System.getenv("MONGO_URI");
    private static final String TOPIC = "high_volume_data";
    private static final String APP_ROLE = System.getenv("APP_ROLE"); // "PRODUCER" or "CONSUMER"
    private static final String INSTANCE_ID = System.getenv("INSTANCE_ID"); // e.g., "Producer1"

    public static void main(String[] args) {
        if ("PRODUCER".equalsIgnoreCase(APP_ROLE)) {
            runProducer();
        } else if ("CONSUMER".equalsIgnoreCase(APP_ROLE)) {
            runConsumer();
        } else {
            System.err.println("Invalid APP_ROLE. Please set to PRODUCER or CONSUMER");
            System.exit(1);
        }
    }

    private static void runProducer() {
        System.out.println("Starting Instance: " + INSTANCE_ID + " as PRODUCER");

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        // Performance Tuning for Millions of records
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 65536); // 64KB
        props.put(ProducerConfig.LINGER_MS_CONFIG, 20); // Wait for batch to fill
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");
        props.put(ProducerConfig.ACKS_CONFIG, "1"); // Faster than 'all'

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);
        AtomicInteger count = new AtomicInteger(0);

        try {
            while (true) {
                String key = UUID.randomUUID().toString();
                String value = "{\"id\":\"" + key + "\", \"msg\":\"Data from " + INSTANCE_ID + " count: " + count.get()
                        + "\", \"val\":" + Math.random() + "}";

                producer.send(new ProducerRecord<>(TOPIC, key, value), (meta, ex) -> {
                    if (ex == null) {
                        if (count.incrementAndGet() % 10000 == 0) {
                            System.out.println(INSTANCE_ID + " sent " + count.get() + " messages");
                        }
                    }
                });

                if (count.get() >= 1000000) { // Stop after sending 1 million messages
                    break;
                }
            }
        } finally {
            producer.close();
        }
    }

    private static void runConsumer() {
        System.out.println("Starting Instance: " + INSTANCE_ID + " as CONSUMER");

        // MongoDB Setup
        MongoClient mongoClient = MongoClients.create(MONGO_URI);
        MongoDatabase database = mongoClient.getDatabase("kafka_db");
        MongoCollection<Document> collection = database.getCollection("metrics");

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "ecs-consumer-group"); // Same group for scaling
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        // CRITICAL TUNING FOR 1000 BATCHES
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1000); // 1000 records at a time

        // Give the consumer 5 minutes to process 1000 records before timing out
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300000);

        // Fetch up to 50MB of data at once to ensure full 1000 record batches
        props.put(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, 52428800);

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList(TOPIC));

        List<Document> buffer = new ArrayList<>();
        int BATCH_SIZE = 1000; // Critical for MongoDB performance

        try {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

                if (records.isEmpty())
                    continue;

                System.out.println(INSTANCE_ID + " polled " + records.count() + " records");

                long startTime = System.currentTimeMillis();
                List<WriteModel<Document>> bulkOperations = new ArrayList<>(records.count());

                for (ConsumerRecord<String, String> record : records) {
                    // Parse JSON string to Mongo Document
                    Document doc = Document.parse(record.value());
                    doc.append("processedBy", INSTANCE_ID);

                    String eventId = doc.getString("id");

                    // Upsert operation
                    UpdateOneModel<Document> upsert = new UpdateOneModel<>(
                            new Document("id", eventId),
                            new Document("$set", doc),
                            new UpdateOptions().upsert(true));

                    bulkOperations.add(upsert);
                }

                // Execute Bulk Write to MongoDB
                if (!bulkOperations.isEmpty()) {
                    // ordered(false) allows Mongo to insert in parallel
                    collection.bulkWrite(bulkOperations, new BulkWriteOptions().ordered(false));
                }

                // Commit Kafka offsets AFTER successful DB write
                consumer.commitSync();

                long endTime = System.currentTimeMillis();
                System.out.println("Processed batch of " + records.count() + " in " + (endTime - startTime) + "ms");
            }
        } finally {
            consumer.close();
            mongoClient.close();
        }
    }
}