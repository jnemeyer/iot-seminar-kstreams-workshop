# Exercise 1 Solution: Basic Filtering

This file contains the complete solutions for Exercise 1: Basic Filtering.

## Task 1.1: Filter by Sensor Type

Filter the stream to show only temperature readings and output to the `exercise1-temperature` topic.

```java
KStream<String, SensorReading> temperatureReadings = sensorReadings
    .filter((key, reading) -> reading.getSensorType() == SensorType.TEMPERATURE);

// Send to topic for viewing in AKHQ
temperatureReadings.to("exercise1-temperature", 
    Produced.with(Serdes.String(), new JsonSerde<>(SensorReading.class)));

// Also log to console
temperatureReadings.foreach((key, reading) -> 
    System.out.println("🌡️ Temperature: " + reading.getSensorId() + " = " + reading.getValue() + reading.getUnit()));
```

## Task 1.2: Filter by Location

Filter readings to show only sensors from "building-A" locations and output to the `exercise1-building-a` topic.

```java
KStream<String, SensorReading> buildingAReadings = sensorReadings
    .filter((key, reading) -> reading.getLocation().contains("building-A"));

// Send to topic for viewing in AKHQ
buildingAReadings.to("exercise1-building-a", 
    Produced.with(Serdes.String(), new JsonSerde<>(SensorReading.class)));

// Also log to console
buildingAReadings.foreach((key, reading) -> 
    System.out.println("🏢 Building A: " + reading.getSensorId() + " at " + reading.getLocation()));
```

## Task 1.3: Filter Low Battery Sensors

Create an alert stream for sensors with low battery levels and output to the `exercise1-low-battery` topic.

```java
KStream<String, SensorReading> lowBatteryAlerts = sensorReadings
    .filter((key, reading) -> reading.hasLowBattery());

// Send to topic for viewing in AKHQ
lowBatteryAlerts.to("exercise1-low-battery", 
    Produced.with(Serdes.String(), new JsonSerde<>(SensorReading.class)));

// Also log to console
lowBatteryAlerts.foreach((key, reading) -> 
    System.out.println("🔋 LOW BATTERY: " + reading.getSensorId() + 
                      " at " + reading.getLocation() + 
                      " (" + reading.getMetadata().get("batteryLevel") + "%)"));
```

## Complete Solution

Replace the TODO section in `SensorStreamTopology.java` with:

```java
// Task 1.1: Filter temperature readings
KStream<String, SensorReading> temperatureReadings = sensorReadings
    .filter((key, reading) -> reading.getSensorType() == SensorType.TEMPERATURE);

// Task 1.2: Filter by location
KStream<String, SensorReading> buildingAReadings = sensorReadings
    .filter((key, reading) -> reading.getLocation().contains("building-A"));

// Task 1.3: Low battery alerts
KStream<String, SensorReading> lowBatteryAlerts = sensorReadings
    .filter((key, reading) -> reading.hasLowBattery());

// Send filtered results to topics for viewing in AKHQ
temperatureReadings.to("exercise1-temperature", 
    Produced.with(Serdes.String(), new JsonSerde<>(SensorReading.class)));

buildingAReadings.to("exercise1-building-a", 
    Produced.with(Serdes.String(), new JsonSerde<>(SensorReading.class)));

lowBatteryAlerts.to("exercise1-low-battery", 
    Produced.with(Serdes.String(), new JsonSerde<>(SensorReading.class)));

// Also print results to console
temperatureReadings.foreach((key, reading) -> 
    System.out.println("🌡️ Temperature: " + reading.getSensorId() + " = " + reading.getValue() + reading.getUnit()));

buildingAReadings.foreach((key, reading) -> 
    System.out.println("🏢 Building A: " + reading.getSensorId() + " at " + reading.getLocation()));

lowBatteryAlerts.foreach((key, reading) -> 
    System.out.println("🔋 LOW BATTERY: " + reading.getSensorId() + " (" + reading.getMetadata().get("batteryLevel") + "%)"));
```

## Key Learning Points

- **`.filter()`** operation uses predicate functions `(key, value) -> boolean`
- **Multiple streams** can be created from one source stream
- **Topic output** allows viewing results in AKHQ
- **Method chaining** enables clean, readable stream processing code
- **Console logging** provides immediate feedback during development