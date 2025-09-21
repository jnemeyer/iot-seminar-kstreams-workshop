# Exercise 5 Solution: Stream-Table Joins

This file contains the complete solutions for Exercise 5: Stream-Table Joins.

## Task 5.1: Basic Stream-Table Join

Join sensor readings with configuration data to create enriched readings that include sensor metadata.

```java
// Create a KTable from the sensor-config topic
KTable<String, String> sensorConfigTable = streamsBuilder
    .table("sensor-config", Consumed.with(Serdes.String(), Serdes.String()));

// Re-key sensor readings by sensorId to match config table key
KStream<String, SensorReading> sensorsBySensorId = sensorReadings
    .selectKey((key, reading) -> reading.getSensorId());

// Left join to handle sensors without configuration
KStream<String, String> enrichedReadings = sensorsBySensorId
    .leftJoin(sensorConfigTable, (reading, config) -> {
        if (config != null) {
            // Parse the config JSON (simplified - in production use proper JSON parsing)
            String configSummary = config.substring(0, Math.min(100, config.length()));
            return String.format("Sensor: %s | Type: %s | Value: %.2f %s | Location: %s | Config: %s",
                                reading.getSensorId(),
                                reading.getSensorType(),
                                reading.getValue(),
                                reading.getUnit(),
                                reading.getLocation(),
                                configSummary);
        } else {
            return String.format("Sensor: %s | Type: %s | Value: %.2f %s | Location: %s | Config: NONE",
                                reading.getSensorId(),
                                reading.getSensorType(),
                                reading.getValue(),
                                reading.getUnit(),
                                reading.getLocation());
        }
    });

// Send enriched readings to topic
enrichedReadings.to("exercise5-enriched-readings", 
    Produced.with(Serdes.String(), Serdes.String()));
```

## Task 5.2: Dynamic Threshold Alerts

Use the configuration data to apply dynamic alert thresholds - each sensor can have its own threshold value.

```java
// Join sensor readings with config and apply dynamic thresholds
KStream<String, String> thresholdAlerts = sensorsBySensorId
    .join(sensorConfigTable, (reading, config) -> {
        // Parse JSON to extract threshold and calibration offset
        // This is simplified - in production, use proper JSON parsing library
        try {
            // Extract threshold from JSON string (simplified parsing)
            double threshold = extractThresholdFromConfig(config);
            double calibrationOffset = extractCalibrationFromConfig(config);
            String owner = extractOwnerFromConfig(config);
            
            // Apply calibration
            double calibratedValue = reading.getValue() + calibrationOffset;
            
            // Check if threshold is exceeded
            if (calibratedValue > threshold) {
                return String.format("🚨 THRESHOLD ALERT | Sensor: %s | Value: %.2f %s (Calibrated) | Threshold: %.2f | Owner: %s | Location: %s",
                                   reading.getSensorId(),
                                   calibratedValue,
                                   reading.getUnit(),
                                   threshold,
                                   owner,
                                   reading.getLocation());
            }
            return null; // No alert needed
        } catch (Exception e) {
            return null; // Skip malformed config
        }
    })
    .filter((key, alert) -> alert != null); // Only keep actual alerts

// Send threshold alerts to topic
thresholdAlerts.to("exercise5-threshold-alerts", 
    Produced.with(Serdes.String(), Serdes.String()));

// Helper methods for parsing JSON (simplified)
private double extractThresholdFromConfig(String config) {
    // Simplified JSON parsing - in production use Jackson or similar
    String[] parts = config.split("\"alertThreshold\":");
    if (parts.length > 1) {
        String thresholdPart = parts[1].split(",")[0].trim();
        return Double.parseDouble(thresholdPart);
    }
    return Double.MAX_VALUE; // Default to no alerts
}

private double extractCalibrationFromConfig(String config) {
    String[] parts = config.split("\"calibrationOffset\":");
    if (parts.length > 1) {
        String offsetPart = parts[1].split(",")[0].trim();
        return Double.parseDouble(offsetPart);
    }
    return 0.0; // Default to no calibration
}

private String extractOwnerFromConfig(String config) {
    String[] parts = config.split("\"owner\":\"");
    if (parts.length > 1) {
        return parts[1].split("\"")[0];
    }
    return "unknown";
}
```

## Complete Solution

Add this to your `SensorStreamTopology.java`:

```java
// Import required classes
import org.apache.kafka.streams.kstream.KTable;

// Create a KTable from the sensor-config topic
KTable<String, String> sensorConfigTable = streamsBuilder
    .table("sensor-config", Consumed.with(Serdes.String(), Serdes.String()));

// Re-key sensor readings by sensorId to match config table key
KStream<String, SensorReading> sensorsByReading = sensorReadings
    .selectKey((key, reading) -> reading.getSensorId());

// Task 5.1: Basic Stream-Table Join for enriched readings
KStream<String, String> enrichedReadings = sensorsByReading
    .leftJoin(sensorConfigTable, (reading, config) -> {
        if (config != null) {
            return String.format("✨ ENRICHED | Sensor: %s | Type: %s | Value: %.2f %s | Location: %s | Has Config: YES",
                                reading.getSensorId(),
                                reading.getSensorType(),
                                reading.getValue(),
                                reading.getUnit(),
                                reading.getLocation());
        } else {
            return String.format("📊 BASIC | Sensor: %s | Type: %s | Value: %.2f %s | Location: %s | Has Config: NO",
                                reading.getSensorId(),
                                reading.getSensorType(),
                                reading.getValue(),
                                reading.getUnit(),
                                reading.getLocation());
        }
    });

// Task 5.2: Dynamic threshold alerts using config data
KStream<String, String> thresholdAlerts = sensorsByReading
    .join(sensorConfigTable, (reading, config) -> {
        try {
            // Simple JSON parsing for workshop (use proper JSON library in production)
            double threshold = parseJsonValue(config, "alertThreshold", Double.MAX_VALUE);
            double calibrationOffset = parseJsonValue(config, "calibrationOffset", 0.0);
            String owner = parseJsonString(config, "owner", "unknown");
            
            // Apply calibration
            double calibratedValue = reading.getValue() + calibrationOffset;
            
            // Check if threshold is exceeded
            if (calibratedValue > threshold) {
                return String.format("🚨 THRESHOLD EXCEEDED | Sensor: %s | Value: %.1f %s | Threshold: %.1f | Owner: %s | Location: %s",
                                   reading.getSensorId(),
                                   calibratedValue,
                                   reading.getUnit(),
                                   threshold,
                                   owner,
                                   reading.getLocation());
            }
            return null; // No alert needed
        } catch (Exception e) {
            return null; // Skip malformed config
        }
    })
    .filter((key, alert) -> alert != null); // Only keep actual alerts

// Send results to topics for viewing in AKHQ
enrichedReadings.to("exercise5-enriched-readings", 
    Produced.with(Serdes.String(), Serdes.String()));

thresholdAlerts.to("exercise5-threshold-alerts", 
    Produced.with(Serdes.String(), Serdes.String()));

// Also print results to console
enrichedReadings.foreach((sensorId, enriched) -> 
    System.out.println("💎 Enriched: " + enriched));

thresholdAlerts.foreach((sensorId, alert) -> 
    System.out.println("🚨 Alert: " + alert));

// Helper methods for simple JSON parsing (workshop-friendly)
private double parseJsonValue(String json, String key, double defaultValue) {
    try {
        String pattern = "\"" + key + "\":";
        int start = json.indexOf(pattern);
        if (start == -1) return defaultValue;
        
        start += pattern.length();
        int end = json.indexOf(",", start);
        if (end == -1) end = json.indexOf("}", start);
        
        String valueStr = json.substring(start, end).trim();
        return Double.parseDouble(valueStr);
    } catch (Exception e) {
        return defaultValue;
    }
}

private String parseJsonString(String json, String key, String defaultValue) {
    try {
        String pattern = "\"" + key + "\":\"";
        int start = json.indexOf(pattern);
        if (start == -1) return defaultValue;
        
        start += pattern.length();
        int end = json.indexOf("\"", start);
        
        return json.substring(start, end);
    } catch (Exception e) {
        return defaultValue;
    }
}
```

## Key Learning Points

- **Stream-table joins** enrich streaming events with reference data
- **KTable semantics** - represents the latest state for each key, automatically handles updates
- **Left joins** handle cases where reference data might be missing
- **Re-keying streams** ensures join compatibility between stream and table keys
- **Dynamic configuration** allows real-time updates to processing logic without code changes
- **Table updates** automatically affect future stream-table join results
- **Join cardinality** - stream-table joins produce one result per stream event (if joined)
- **State management** - KTables maintain local state for efficient joins