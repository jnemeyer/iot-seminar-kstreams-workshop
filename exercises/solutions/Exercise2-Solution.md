# Exercise 2 Solution: Transformations

This file contains the complete solutions for Exercise 2: Transformations.

## Task 2.1: Temperature Unit Conversion

Convert temperature readings from Celsius to Fahrenheit and output to the `exercise2-temperature-f` topic.

**Formula:** `°F = °C × 9/5 + 32`

```java
KStream<String, ProcessedReading> fahrenheitReadings = sensorReadings
    .filter((key, reading) -> reading.getSensorType() == SensorType.TEMPERATURE)
    .map((key, reading) -> {
        double fahrenheit = reading.getValue() * 9.0 / 5.0 + 32.0;
        ProcessedReading processed = new ProcessedReading(
            reading.getSensorId(),
            reading.getSensorType(),
            reading.getLocation(),
            reading.getTimestamp(),
            reading.getValue(),
            fahrenheit,
            "°F",
            "celsius_to_fahrenheit"
        );
        return KeyValue.pair(key, processed);
    });

// Send to topic for viewing in AKHQ
fahrenheitReadings.to("exercise2-temperature-f", 
    Produced.with(Serdes.String(), new JsonSerde<>(ProcessedReading.class)));
```

## Task 2.2: Normalize Sensor Values

Transform all sensor readings to normalize values to 0-100 scale and output to the `exercise2-normalized` topic.

```java
KStream<String, ProcessedReading> normalizedReadings = sensorReadings
    .map((key, reading) -> {
        // Define ranges for each sensor type
        double min, max;
        switch (reading.getSensorType()) {
            case TEMPERATURE: min = -20; max = 50; break;
            case HUMIDITY: min = 0; max = 100; break;
            case PRESSURE: min = 950; max = 1050; break;
            case LIGHT: min = 0; max = 10000; break;
            case AIR_QUALITY: min = 0; max = 500; break;
            case MOTION: min = 0; max = 1; break;
            default: min = 0; max = 100;
        }
        
        double normalized = ((reading.getValue() - min) / (max - min)) * 100.0;
        normalized = Math.max(0, Math.min(100, normalized)); // Clamp to 0-100
        
        ProcessedReading processed = new ProcessedReading(
            reading.getSensorId(),
            reading.getSensorType(),
            reading.getLocation(),
            Instant.now(), // Processing timestamp
            reading.getValue(),
            Math.round(normalized * 10.0) / 10.0, // Round to 1 decimal
            "%",
            "normalized_0_100"
        );
        return KeyValue.pair(key, processed);
    });

// Send to topic for viewing in AKHQ
normalizedReadings.to("exercise2-normalized", 
    Produced.with(Serdes.String(), new JsonSerde<>(ProcessedReading.class)));
```

## Task 2.3: Add Processing Metadata

Add processing timestamps and enrichment metadata to all readings and output to the `exercise2-enriched` topic.

```java
KStream<String, ProcessedReading> enrichedReadings = sensorReadings
    .map((key, reading) -> {
        // Add processing timestamp and enrichment info
        String enrichmentType;
        double enrichedValue = reading.getValue();
        
        // Add some contextual enrichment based on sensor type
        switch (reading.getSensorType()) {
            case TEMPERATURE:
                enrichmentType = reading.getValue() > 25 ? "warm" : reading.getValue() < 18 ? "cold" : "comfortable";
                break;
            case HUMIDITY:  
                enrichmentType = reading.getValue() > 70 ? "humid" : reading.getValue() < 30 ? "dry" : "optimal";
                break;
            case AIR_QUALITY:
                enrichmentType = reading.getValue() > 150 ? "poor" : reading.getValue() > 50 ? "moderate" : "good";
                break;
            case MOTION:
                enrichmentType = reading.getValue() > 0.5 ? "active" : "inactive";
                break;
            default:
                enrichmentType = "processed";
        }
        
        ProcessedReading processed = new ProcessedReading(
            reading.getSensorId(),
            reading.getSensorType(),
            reading.getLocation(),
            Instant.now(), // Processing timestamp
            reading.getValue(),
            enrichedValue,
            reading.getUnit(),
            "enriched_" + enrichmentType
        );
        
        return KeyValue.pair(key, processed);
    });

// Send to topic for viewing in AKHQ
enrichedReadings.to("exercise2-enriched", 
    Produced.with(Serdes.String(), new JsonSerde<>(ProcessedReading.class)));
```

## Complete Solution

Add this to your `SensorStreamTopology.java`:

```java
// Task 2.1: Temperature conversion to Fahrenheit
KStream<String, ProcessedReading> temperatureInFahrenheit = sensorReadings
    .filter((key, reading) -> reading.getSensorType() == SensorType.TEMPERATURE)
    .map((key, reading) -> {
        double fahrenheit = reading.getValue() * 9.0 / 5.0 + 32.0;
        ProcessedReading processed = new ProcessedReading(
            reading.getSensorId(),
            reading.getSensorType(), 
            reading.getLocation(),
            reading.getTimestamp(),
            reading.getValue(),
            Math.round(fahrenheit * 10.0) / 10.0,
            "°F",
            "celsius_to_fahrenheit"
        );
        return KeyValue.pair(key, processed);
    });

// Task 2.2: Normalize all sensor values to 0-100 scale
KStream<String, ProcessedReading> normalizedReadings = sensorReadings
    .map((key, reading) -> {
        // Define ranges for each sensor type
        double min, max;
        switch (reading.getSensorType()) {
            case TEMPERATURE: min = -20; max = 50; break;
            case HUMIDITY: min = 0; max = 100; break;
            case PRESSURE: min = 950; max = 1050; break;
            case LIGHT: min = 0; max = 10000; break;
            case AIR_QUALITY: min = 0; max = 500; break;
            case MOTION: min = 0; max = 1; break;
            default: min = 0; max = 100;
        }
        
        double normalized = ((reading.getValue() - min) / (max - min)) * 100.0;
        normalized = Math.max(0, Math.min(100, normalized)); // Clamp to 0-100
        
        ProcessedReading processed = new ProcessedReading(
            reading.getSensorId(),
            reading.getSensorType(),
            reading.getLocation(),
            Instant.now(),
            reading.getValue(),
            Math.round(normalized * 10.0) / 10.0,
            "%",
            "normalized_0_100"
        );
        return KeyValue.pair(key, processed);
    });

// Task 2.3: Add enrichment metadata
KStream<String, ProcessedReading> enrichedReadings = sensorReadings
    .map((key, reading) -> {
        String enrichmentType;
        switch (reading.getSensorType()) {
            case TEMPERATURE:
                enrichmentType = reading.getValue() > 25 ? "warm" : reading.getValue() < 18 ? "cold" : "comfortable";
                break;
            case HUMIDITY:  
                enrichmentType = reading.getValue() > 70 ? "humid" : reading.getValue() < 30 ? "dry" : "optimal";
                break;
            case AIR_QUALITY:
                enrichmentType = reading.getValue() > 150 ? "poor" : reading.getValue() > 50 ? "moderate" : "good";
                break;
            case MOTION:
                enrichmentType = reading.getValue() > 0.5 ? "active" : "inactive";
                break;
            default:
                enrichmentType = "processed";
        }
        
        ProcessedReading processed = new ProcessedReading(
            reading.getSensorId(), reading.getSensorType(), reading.getLocation(),
            Instant.now(), reading.getValue(), reading.getValue(), 
            reading.getUnit(), "enriched_" + enrichmentType
        );
        return KeyValue.pair(key, processed);
    });

// Send to dedicated topics for each transformation
temperatureInFahrenheit.to("exercise2-temperature-f", 
    Produced.with(Serdes.String(), new JsonSerde<>(ProcessedReading.class)));

normalizedReadings.to("exercise2-normalized", 
    Produced.with(Serdes.String(), new JsonSerde<>(ProcessedReading.class)));

enrichedReadings.to("exercise2-enriched", 
    Produced.with(Serdes.String(), new JsonSerde<>(ProcessedReading.class)));

// Also log the transformations
temperatureInFahrenheit.foreach((key, processed) -> 
    System.out.println("🌡️ Converted: " + processed.getOriginalValue() + "°C → " + 
                      processed.getProcessedValue() + "°F"));

normalizedReadings.foreach((key, processed) -> 
    System.out.println("📊 Normalized: " + processed.getSensorType() + " " + 
                      processed.getOriginalValue() + " → " + processed.getProcessedValue() + "%"));

enrichedReadings.foreach((key, processed) -> 
    System.out.println("✨ Enriched: " + processed.getSensorId() + " → " + processed.getProcessingType()));
```

## Key Learning Points

- **`.map()`** transforms data structures and returns `KeyValue.pair()`
- **Conditional processing** with switch statements for different sensor types
- **Mathematical transformations** like unit conversion and normalization
- **ProcessedReading model** stores both original and processed values
- **Multiple transformations** can be applied to the same source stream
- **Topic output** enables real-time observation of transformations in AKHQ