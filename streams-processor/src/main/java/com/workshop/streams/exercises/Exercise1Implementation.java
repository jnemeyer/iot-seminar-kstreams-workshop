package com.workshop.streams.exercises;

import org.apache.kafka.streams.kstream.KStream;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import com.workshop.streams.model.SensorReading;

/**
 * Exercise 1: Basic Filtering Implementation
 * 
 * This class demonstrates how to filter sensor data streams based on different criteria:
 * 1. Filter by sensor type (temperature only)
 * 2. Filter by location (building-A locations only)  
 * 3. Filter sensors with low battery warnings
 * 
 * Each filtered stream is output to a dedicated Kafka topic for observation in AKHQ.
 */
@Component
public class Exercise1Implementation {

    @Value("${workshop.topics.exercise1.temperature}")
    private String temperatureTopicName;
    
    @Value("${workshop.topics.exercise1.building-a}")
    private String buildingATopicName;
    
    @Value("${workshop.topics.exercise1.low-battery}")
    private String lowBatteryTopicName;

    /**
     * Implements all Exercise 1 filtering tasks
     * 
     * @param sensorReadings The input stream of sensor readings
     */
    public void implementExercise1(KStream<String, SensorReading> sensorReadings) {
        
        // Task 1.1: Filter by Sensor Type - Temperature Only
        filterTemperatureReadings(sensorReadings);
        
        // Task 1.2: Filter by Location - Building-A Only
        filterBuildingAReadings(sensorReadings);
        
        // Task 1.3: Filter Low Battery Sensors
        filterLowBatteryReadings(sensorReadings);
    }

    /**
     * Task 1.1: Filter Temperature Readings
     * 
     * Filters the stream to show only temperature sensor readings.
     * Results are sent to the exercise1-temperature topic.
     */
    private void filterTemperatureReadings(KStream<String, SensorReading> sensorReadings) {
    }

    /**
     * Task 1.2: Filter by Location - Building-A
     * 
     * Filters readings to show only sensors from "building-A" locations.
     * Results are sent to the exercise1-building-a topic.
     */
    private void filterBuildingAReadings(KStream<String, SensorReading> sensorReadings) {
    }

    /**
     * Task 1.3: Filter Low Battery Sensors
     * 
     * Creates an alert stream for sensors with low battery levels.
     * Results are sent to the exercise1-low-battery topic.
     */
    private void filterLowBatteryReadings(KStream<String, SensorReading> sensorReadings) {}
}
