# Exercise 3 Solution: Aggregations

This file contains the complete solutions for Exercise 3: Aggregations.

## Task 3.1: Count by Sensor Type

Count how many readings we receive for each sensor type and output to the `exercise3-sensor-counts` topic.

```java
KTable<String, Long> sensorTypeCounts = sensorReadings
    .groupBy((key, reading) -> reading.getSensorType().toString(), 
             Grouped.with(Serdes.String(), new JsonSerde<>(SensorReading.class)))
    .count();

// Send counts to topic for viewing in AKHQ
sensorTypeCounts.toStream().to("exercise3-sensor-counts", 
    Produced.with(Serdes.String(), Serdes.Long()));

// Also print the counts
sensorTypeCounts.toStream().foreach((sensorType, count) -> 
    System.out.println("📊 " + sensorType + " count: " + count));
```

## Task 3.2: Average Temperature by Location

Calculate the average temperature for each location and output to the `exercise3-temp-averages` topic.

```java
// Use a simple string format to store aggregated averages
KTable<String, String> avgTempByLocation = sensorReadings
    .filter((key, reading) -> reading.getSensorType() == SensorType.TEMPERATURE)
    .groupBy((key, reading) -> reading.getLocation(),
             Grouped.with(Serdes.String(), new JsonSerde<>(SensorReading.class)))
    .aggregate(
        () -> "0.0,0", // "sum,count"
        (location, reading, aggregate) -> {
            String[] parts = aggregate.split(",");
            double sum = Double.parseDouble(parts[0]) + reading.getValue();
            int count = Integer.parseInt(parts[1]) + 1;
            return sum + "," + count;
        },
        Materialized.with(Serdes.String(), Serdes.String())
    )
    .mapValues(aggregate -> {
        String[] parts = aggregate.split(",");
        double sum = Double.parseDouble(parts[0]);
        int count = Integer.parseInt(parts[1]);
        double average = count > 0 ? sum / count : 0.0;
        return String.format("%.1f°C", average);
    });

// Send averages to topic for viewing in AKHQ
avgTempByLocation.toStream().to("exercise3-temp-averages", 
    Produced.with(Serdes.String(), Serdes.String()));
```

## Task 3.3: Maximum Temperature using Reduce

Find the maximum temperature for each location using the `.reduce()` operation and output to the `exercise3-max-temperatures` topic.

```java
KTable<String, SensorReading> maxTempByLocation = sensorReadings
    .filter((key, reading) -> reading.getSensorType() == SensorType.TEMPERATURE)
    .groupBy((key, reading) -> reading.getLocation(),
             Grouped.with(Serdes.String(), new JsonSerde<>(SensorReading.class)))
    .reduce((reading1, reading2) -> 
        reading1.getValue() > reading2.getValue() ? reading1 : reading2);

// Convert to string format for the topic
KStream<String, String> maxTempStream = maxTempByLocation.toStream()
    .mapValues(reading -> String.format("%.1f°C (Sensor: %s)", 
                                       reading.getValue(), reading.getSensorId()));

// Send to topic for viewing in AKHQ
maxTempStream.to("exercise3-max-temperatures", 
    Produced.with(Serdes.String(), Serdes.String()));

// Also print max temperatures
maxTempStream.foreach((location, maxTemp) -> 
    System.out.println("🔥 Max temperature at " + location + ": " + maxTemp));
```

## Complete Solution

Add this to your `SensorStreamTopology.java`:

```java
// Import required classes at the top
import org.apache.kafka.streams.kstream.*;
import java.time.Duration;

// Task 3.1: Count by sensor type
KTable<String, Long> sensorTypeCounts = sensorReadings
    .groupBy((key, reading) -> reading.getSensorType().toString(),
             Grouped.with(Serdes.String(), new JsonSerde<>(SensorReading.class)))
    .count();

// Task 3.2: Average temperature by location using string aggregation
KTable<String, String> avgTempByLocation = sensorReadings
    .filter((key, reading) -> reading.getSensorType() == SensorType.TEMPERATURE)
    .groupBy((key, reading) -> reading.getLocation(),
             Grouped.with(Serdes.String(), new JsonSerde<>(SensorReading.class)))
    .aggregate(
        () -> "0.0,0", // "sum,count"
        (location, reading, aggregate) -> {
            String[] parts = aggregate.split(",");
            double sum = Double.parseDouble(parts[0]) + reading.getValue();
            int count = Integer.parseInt(parts[1]) + 1;
            return sum + "," + count;
        },
        Materialized.with(Serdes.String(), Serdes.String())
    )
    .mapValues(aggregate -> {
        String[] parts = aggregate.split(",");
        double sum = Double.parseDouble(parts[0]);
        int count = Integer.parseInt(parts[1]);
        double average = count > 0 ? sum / count : 0.0;
        return String.format("%.1f°C", average);
    });

// Task 3.3: Maximum temperature using reduce
KTable<String, SensorReading> maxTempByLocation = sensorReadings
    .filter((key, reading) -> reading.getSensorType() == SensorType.TEMPERATURE)
    .groupBy((key, reading) -> reading.getLocation(),
             Grouped.with(Serdes.String(), new JsonSerde<>(SensorReading.class)))
    .reduce((reading1, reading2) -> 
        reading1.getValue() > reading2.getValue() ? reading1 : reading2);

// Convert to string format for topic output
KStream<String, String> maxTempStream = maxTempByLocation.toStream()
    .mapValues(reading -> String.format("%.1f°C (Sensor: %s)", 
                                       reading.getValue(), reading.getSensorId()));

// Send results to topics for viewing in AKHQ
sensorTypeCounts.toStream().to("exercise3-sensor-counts", 
    Produced.with(Serdes.String(), Serdes.Long()));

avgTempByLocation.toStream().to("exercise3-temp-averages", 
    Produced.with(Serdes.String(), Serdes.String()));

maxTempStream.to("exercise3-max-temperatures", 
    Produced.with(Serdes.String(), Serdes.String()));

// Also print aggregation results
sensorTypeCounts.toStream().foreach((sensorType, count) -> 
    System.out.println("📊 " + sensorType + ": " + count + " readings"));

avgTempByLocation.toStream().foreach((location, avgTemp) -> 
    System.out.println("🌡️ Average temp at " + location + ": " + avgTemp));

maxTempStream.foreach((location, maxTemp) -> 
    System.out.println("🔥 Max temperature at " + location + ": " + maxTemp));
```

## Simplified Version (Alternative Approach)

If you encounter serialization issues, here's a simpler version:

```java
// Simple counting by sensor type (as string)
sensorReadings
    .groupBy((key, reading) -> reading.getSensorType().toString())
    .count()
    .toStream()
    .foreach((type, count) -> System.out.println("Count " + type + ": " + count));

// Temperature readings with location grouping
sensorReadings
    .filter((key, reading) -> reading.getSensorType() == SensorType.TEMPERATURE)
    .foreach((key, reading) -> 
        System.out.println("Temp at " + reading.getLocation() + ": " + reading.getValue()));
```

## Key Learning Points

- **`.groupBy()`** partitions data streams for aggregation
- **`.count()`** creates running counts that update with each new record
- **`.aggregate()`** enables custom aggregation logic with initializer, aggregator, and materializer
- **`.reduce()`** combines values using a binary operation (like finding max/min)
- **KTable vs KStream** semantics - KTables represent evolving state, KStreams represent event flows
- **Materialized views** can be queried and provide state store backing
- **String-based aggregation** simplifies serialization challenges in workshop environments