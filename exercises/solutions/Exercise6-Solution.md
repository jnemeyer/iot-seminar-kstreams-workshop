# Exercise 6 Solution: Windowed Aggregations

This file contains the complete solutions for Exercise 6: Windowed Aggregations.

## Task 6.1: Tumbling Window Activity Count

Count sensor readings in 1-minute tumbling windows to detect activity patterns and output to the `exercise6-activity-windows` topic.

```java
KTable<Windowed<String>, Long> tumblingWindowCounts = sensorReadings
    .groupBy((key, reading) -> reading.getLocation(),
             Grouped.with(Serdes.String(), new JsonSerde<>(SensorReading.class)))
    .windowedBy(TimeWindows.of(Duration.ofMinutes(1)))
    .count();

// Convert windowed results to simple key-value pairs for the topic
KStream<String, String> tumblingActivity = tumblingWindowCounts.toStream()
    .map((windowedKey, count) -> {
        String location = windowedKey.key();
        long windowStart = windowedKey.window().start();
        long windowEnd = windowedKey.window().end();
        String key = location + "-" + windowStart;
        String value = String.format("Location: %s, Window: %s-%s, Count: %d", 
                                    location, 
                                    Instant.ofEpochMilli(windowStart),
                                    Instant.ofEpochMilli(windowEnd),
                                    count);
        return KeyValue.pair(key, value);
    });

// Send to topic for viewing in AKHQ
tumblingActivity.to("exercise6-activity-windows", 
    Produced.with(Serdes.String(), Serdes.String()));

// Also print tumbling window results
tumblingActivity.foreach((key, activity) -> 
    System.out.println("📊 Tumbling: " + activity));
```

## Task 6.2: Hopping Window Temperature Averages

Calculate temperature averages using 1-hour hopping windows (advancing every 15 minutes) and output to the `exercise6-hourly-temp-averages` topic.

```java
KTable<Windowed<String>, String> hoppingTempAverages = sensorReadings
    .filter((key, reading) -> reading.getSensorType() == SensorType.TEMPERATURE)
    .groupBy((key, reading) -> reading.getLocation(),
             Grouped.with(Serdes.String(), new JsonSerde<>(SensorReading.class)))
    .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofHours(1))
                           .advanceBy(Duration.ofMinutes(15)))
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

// Convert hopping window results for topic output
KStream<String, String> hoppingTempStream = hoppingTempAverages.toStream()
    .map((windowedKey, avgTemp) -> {
        String location = windowedKey.key();
        long windowStart = windowedKey.window().start();
        long windowEnd = windowedKey.window().end();
        String key = location + "-" + windowStart;
        String value = String.format("Location: %s, Window: %s-%s, Avg Temp: %s", 
                                    location,
                                    Instant.ofEpochMilli(windowStart),
                                    Instant.ofEpochMilli(windowEnd),
                                    avgTemp);
        return KeyValue.pair(key, value);
    });

// Send to topic for viewing in AKHQ
hoppingTempStream.to("exercise6-hourly-temp-averages", 
    Produced.with(Serdes.String(), Serdes.String()));

// Also print hopping window results
hoppingTempStream.foreach((key, tempAvg) -> 
    System.out.println("🌡️ Hopping: " + tempAvg));
```

## Task 6.3: Session Window Peak Activity Detection

Detect periods of high sensor activity using session windows (group activity bursts separated by 30-second gaps) and output to the `exercise6-peak-activity` topic.

```java
KTable<Windowed<String>, Long> sessionActivityCounts = sensorReadings
    .groupBy((key, reading) -> reading.getLocation(),
             Grouped.with(Serdes.String(), new JsonSerde<>(SensorReading.class)))
    .windowedBy(SessionWindows.ofInactivityGapWithNoGrace(Duration.ofSeconds(30)))
    .count();

// Convert session window results and filter for peak activity (threshold: 5+ readings)
KStream<String, String> peakActivityStream = sessionActivityCounts.toStream()
    .filter((windowedKey, count) -> count >= 5) // Only peak activity periods
    .map((windowedKey, count) -> {
        String location = windowedKey.key();
        long windowStart = windowedKey.window().start();
        long windowEnd = windowedKey.window().end();
        String key = location + "-" + windowStart;
        String value = String.format("PEAK ACTIVITY - Location: %s, Session: %s-%s, Count: %d", 
                                    location,
                                    Instant.ofEpochMilli(windowStart),
                                    Instant.ofEpochMilli(windowEnd),
                                    count);
        return KeyValue.pair(key, value);
    });

// Send to topic for viewing in AKHQ
peakActivityStream.to("exercise6-peak-activity", 
    Produced.with(Serdes.String(), Serdes.String()));

// Also print session window results
peakActivityStream.foreach((key, peakActivity) -> 
    System.out.println("🚀 Session: " + peakActivity));
```

## Complete Solution

Add this to your `SensorStreamTopology.java`:

```java
// Import required classes at the top
import org.apache.kafka.streams.kstream.*;
import java.time.Duration;
import java.time.Instant;

// Task 6.1: Tumbling window activity counts
KTable<Windowed<String>, Long> tumblingWindowCounts = sensorReadings
    .groupBy((key, reading) -> reading.getLocation(),
             Grouped.with(Serdes.String(), new JsonSerde<>(SensorReading.class)))
    .windowedBy(TimeWindows.of(Duration.ofMinutes(1)))
    .count();

KStream<String, String> tumblingActivity = tumblingWindowCounts.toStream()
    .map((windowedKey, count) -> {
        String location = windowedKey.key();
        long windowStart = windowedKey.window().start();
        long windowEnd = windowedKey.window().end();
        String key = location + "-" + windowStart;
        String value = String.format("Location: %s, Window: %s-%s, Count: %d", 
                                    location, 
                                    Instant.ofEpochMilli(windowStart),
                                    Instant.ofEpochMilli(windowEnd),
                                    count);
        return KeyValue.pair(key, value);
    });

// Task 6.2: Hopping window temperature averages
KTable<Windowed<String>, String> hoppingTempAverages = sensorReadings
    .filter((key, reading) -> reading.getSensorType() == SensorType.TEMPERATURE)
    .groupBy((key, reading) -> reading.getLocation(),
             Grouped.with(Serdes.String(), new JsonSerde<>(SensorReading.class)))
    .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofHours(1))
                           .advanceBy(Duration.ofMinutes(15)))
    .aggregate(
        () -> "0.0,0",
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

KStream<String, String> hoppingTempStream = hoppingTempAverages.toStream()
    .map((windowedKey, avgTemp) -> {
        String location = windowedKey.key();
        long windowStart = windowedKey.window().start();
        long windowEnd = windowedKey.window().end();
        String key = location + "-" + windowStart;
        String value = String.format("Location: %s, Window: %s-%s, Avg Temp: %s", 
                                    location,
                                    Instant.ofEpochMilli(windowStart),
                                    Instant.ofEpochMilli(windowEnd),
                                    avgTemp);
        return KeyValue.pair(key, value);
    });

// Task 6.3: Session window peak activity detection
KTable<Windowed<String>, Long> sessionActivityCounts = sensorReadings
    .groupBy((key, reading) -> reading.getLocation(),
             Grouped.with(Serdes.String(), new JsonSerde<>(SensorReading.class)))
    .windowedBy(SessionWindows.ofInactivityGapWithNoGrace(Duration.ofSeconds(30)))
    .count();

KStream<String, String> peakActivityStream = sessionActivityCounts.toStream()
    .filter((windowedKey, count) -> count >= 5)
    .map((windowedKey, count) -> {
        String location = windowedKey.key();
        long windowStart = windowedKey.window().start();
        long windowEnd = windowedKey.window().end();
        String key = location + "-" + windowStart;
        String value = String.format("PEAK ACTIVITY - Location: %s, Session: %s-%s, Count: %d", 
                                    location,
                                    Instant.ofEpochMilli(windowStart),
                                    Instant.ofEpochMilli(windowEnd),
                                    count);
        return KeyValue.pair(key, value);
    });

// Send results to topics for viewing in AKHQ
tumblingActivity.to("exercise6-activity-windows", 
    Produced.with(Serdes.String(), Serdes.String()));

hoppingTempStream.to("exercise6-hourly-temp-averages", 
    Produced.with(Serdes.String(), Serdes.String()));

peakActivityStream.to("exercise6-peak-activity", 
    Produced.with(Serdes.String(), Serdes.String()));

// Also print windowed aggregation results
tumblingActivity.foreach((key, activity) -> 
    System.out.println("📊 Tumbling: " + activity));

hoppingTempStream.foreach((key, tempAvg) -> 
    System.out.println("🌡️ Hopping: " + tempAvg));

peakActivityStream.foreach((key, peakActivity) -> 
    System.out.println("🚀 Session: " + peakActivity));
```

## Alternative Simplified Version

For environments with serialization challenges:

```java
// Simple tumbling window counting
sensorReadings
    .groupBy((key, reading) -> reading.getLocation())
    .windowedBy(TimeWindows.of(Duration.ofMinutes(1)))
    .count()
    .toStream()
    .foreach((windowedLocation, count) -> 
        System.out.println("Window activity at " + windowedLocation.key() + ": " + count));
```

## Key Learning Points

- **Tumbling Windows** create non-overlapping time intervals for discrete time periods
- **Hopping Windows** create overlapping time intervals for sliding window analysis
- **Session Windows** group events separated by periods of inactivity
- **Window semantics** handle late-arriving data and out-of-order processing
- **Time-based aggregations** enable temporal pattern detection in streaming data
- **Window key handling** requires special consideration for serialization and topic output
- **Different window types** provide different analytical perspectives on the same data stream