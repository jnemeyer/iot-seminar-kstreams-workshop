package com.workshop.producer;

import com.workshop.producer.model.SensorReading;
import com.workshop.producer.model.SensorType;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;

public class SensorDataGenerator {
    
    private final Random random = new Random();
    private final Map<String, Double> lastValues = new HashMap<>();
    private final Map<String, Integer> batteryLevels = new HashMap<>();
    
    private final String[] locations = {
        "building-A-floor-1", "building-A-floor-2", "building-A-floor-3",
        "building-B-floor-1", "building-B-floor-2",
        "warehouse-zone-1", "warehouse-zone-2", "warehouse-zone-3",
        "parking-garage", "server-room"
    };

    public SensorReading generateReading(String sensorId, SensorType sensorType, String location) {
        double value = generateRealisticValue(sensorId, sensorType);
        Map<String, Object> metadata = generateMetadata(sensorId);
        
        return new SensorReading(
            sensorId,
            sensorType,
            location,
            Instant.now(),
            value,
            sensorType.getDefaultUnit(),
            metadata
        );
    }

    private double generateRealisticValue(String sensorId, SensorType sensorType) {
        String key = sensorId + "_" + sensorType;
        Double lastValue = lastValues.get(key);
        
        double baseValue;
        if (lastValue == null) {
            baseValue = sensorType.getMinValue() + 
                       (sensorType.getMaxValue() - sensorType.getMinValue()) * random.nextDouble();
        } else {
            double variation = (sensorType.getMaxValue() - sensorType.getMinValue()) * 0.1;
            baseValue = lastValue + (random.nextGaussian() * variation * 0.1);
            
            baseValue = Math.max(sensorType.getMinValue(), 
                               Math.min(sensorType.getMaxValue(), baseValue));
        }
        
        baseValue = addRealisticPatterns(baseValue, sensorType);
        
        if (sensorType == SensorType.MOTION) {
            // Higher motion activity every 2 minutes (simulates people movement patterns)
            long currentMinute = (System.currentTimeMillis() / (1000 * 60)) % 6; // 6-minute cycle
            double motionProbability = (currentMinute % 2 == 0) ? 0.3 : 0.05; // 30% vs 5% activity
            baseValue = random.nextDouble() < motionProbability ? 1 : 0;
        }
        
        lastValues.put(key, baseValue);
        return Math.round(baseValue * 100.0) / 100.0;
    }

    private double addRealisticPatterns(double value, SensorType sensorType) {
        long currentMinute = (System.currentTimeMillis() / (1000 * 60)) % 10; // 10-minute cycle
        
        switch (sensorType) {
            case TEMPERATURE:
                // Sine wave temperature cycle over 10 minutes (simulates heating/cooling)
                double tempCycle = Math.sin(2 * Math.PI * currentMinute / 10.0);
                value += tempCycle * 4 + random.nextGaussian() * 0.5; // ±4°C variation
                break;
                
            case HUMIDITY:
                // Higher humidity every 5 minutes (simulates ventilation cycles)
                if (currentMinute % 5 < 2) {
                    value += 8 + random.nextGaussian() * 3;
                }
                break;
                
            case AIR_QUALITY:
                // "Activity bursts" every 3 minutes for 1 minute (simulates people/vehicles)
                if (currentMinute % 3 == 0) {
                    value += 80 + random.nextGaussian() * 25;
                }
                break;
                
            case PRESSURE:
                // Gentle pressure waves over 8 minutes (simulates weather changes)
                double pressureCycle = Math.cos(2 * Math.PI * currentMinute / 8.0);
                value += pressureCycle * 5 + random.nextGaussian() * 1;
                break;
                
            case LIGHT:
                // Light "events" every 4 minutes (simulates lights turning on/off)
                if (currentMinute % 4 < 1) {
                    value += 2000 + random.nextGaussian() * 500;
                }
                break;
        }
        
        return value;
    }

    private Map<String, Object> generateMetadata(String sensorId) {
        Map<String, Object> metadata = new HashMap<>();
        
        Integer batteryLevel = batteryLevels.get(sensorId);
        if (batteryLevel == null) {
            batteryLevel = 80 + random.nextInt(20);
        } else if (random.nextDouble() < 0.01) {
            batteryLevel = Math.max(5, batteryLevel - 1);
        }
        batteryLevels.put(sensorId, batteryLevel);
        
        metadata.put("batteryLevel", batteryLevel);
        metadata.put("signalStrength", -30 - random.nextInt(40));
        
        if (batteryLevel < 20) {
            metadata.put("lowBattery", true);
        }
        
        if (random.nextDouble() < 0.005) {
            metadata.put("error", "sensor_malfunction");
        }
        
        return metadata;
    }

    public String getRandomLocation() {
        return locations[random.nextInt(locations.length)];
    }
}