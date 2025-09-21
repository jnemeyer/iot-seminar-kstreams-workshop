package com.workshop.producer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.workshop.producer.model.SensorReading;
import com.workshop.producer.model.SensorType;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class SensorDataProducer {
    
    private static final Logger logger = LoggerFactory.getLogger(SensorDataProducer.class);
    private static final String TOPIC_NAME = "sensor-readings";
    
    private final KafkaProducer<String, String> producer;
    private final ObjectMapper objectMapper;
    private final SensorDataGenerator dataGenerator;
    private final List<SensorInfo> sensors;
    private final ScheduledExecutorService executor;

    public SensorDataProducer(String bootstrapServers) {
        this.producer = createProducer(bootstrapServers);
        this.objectMapper = createObjectMapper();
        this.dataGenerator = new SensorDataGenerator();
        this.sensors = createSensorList();
        this.executor = Executors.newScheduledThreadPool(4);
        
        Runtime.getRuntime().addShutdownHook(new Thread(this::shutdown));
    }

    private KafkaProducer<String, String> createProducer(String bootstrapServers) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 1);
        
        return new KafkaProducer<>(props);
    }

    private ObjectMapper createObjectMapper() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());
        return mapper;
    }

    private List<SensorInfo> createSensorList() {
        List<SensorInfo> sensors = new ArrayList<>();
        
        for (SensorType type : SensorType.values()) {
            for (int i = 1; i <= 3; i++) {
                String sensorId = type.name().toLowerCase() + "-" + String.format("%03d", i);
                String location = dataGenerator.getRandomLocation();
                sensors.add(new SensorInfo(sensorId, type, location));
            }
        }
        
        return sensors;
    }

    public void startProducing(int intervalSeconds) {
        logger.info("Starting sensor data production with {} sensors, interval: {}s", 
                   sensors.size(), intervalSeconds);
        
        for (SensorInfo sensor : sensors) {
            executor.scheduleAtFixedRate(
                () -> produceSensorReading(sensor),
                0,
                intervalSeconds,
                TimeUnit.SECONDS
            );
        }
    }

    private void produceSensorReading(SensorInfo sensor) {
        try {
            SensorReading reading = dataGenerator.generateReading(
                sensor.sensorId, sensor.sensorType, sensor.location);
            
            String jsonValue = objectMapper.writeValueAsString(reading);
            
            ProducerRecord<String, String> record = new ProducerRecord<>(
                TOPIC_NAME, sensor.sensorId, jsonValue);
            
            producer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    logger.error("Failed to send reading for sensor {}: {}", 
                               sensor.sensorId, exception.getMessage());
                } else {
                    logger.debug("Sent reading for sensor {} to partition {} at offset {}", 
                               sensor.sensorId, metadata.partition(), metadata.offset());
                }
            });
            
        } catch (Exception e) {
            logger.error("Error producing sensor reading for {}: {}", sensor.sensorId, e.getMessage());
        }
    }

    public void shutdown() {
        logger.info("Shutting down sensor data producer...");
        executor.shutdown();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
        }
        producer.close();
        logger.info("Sensor data producer shut down complete");
    }

    public static void main(String[] args) {
        String bootstrapServers = args.length > 0 ? args[0] : "localhost:9092";
        int intervalSeconds = args.length > 1 ? Integer.parseInt(args[1]) : 5;
        
        logger.info("Starting Sensor Data Producer");
        logger.info("Bootstrap servers: {}", bootstrapServers);
        logger.info("Interval: {} seconds", intervalSeconds);
        
        SensorDataProducer producer = new SensorDataProducer(bootstrapServers);
        producer.startProducing(intervalSeconds);
        
        try {
            Thread.currentThread().join();
        } catch (InterruptedException e) {
            logger.info("Producer interrupted, shutting down...");
        }
    }

    private static class SensorInfo {
        final String sensorId;
        final SensorType sensorType;
        final String location;

        SensorInfo(String sensorId, SensorType sensorType, String location) {
            this.sensorId = sensorId;
            this.sensorType = sensorType;
            this.location = location;
        }
    }
}