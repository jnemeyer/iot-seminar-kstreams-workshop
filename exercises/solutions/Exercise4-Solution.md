# Exercise 4 Solution: Stream-Stream Joins

This file contains the complete solutions for Exercise 4: Stream-Stream Joins.

## Task 4.1: Temperature-Humidity Comfort Analysis

Join temperature and humidity readings from the same location to calculate comfort index and output to the `exercise4-comfort-analysis` topic.

```java
// Split streams by sensor type and rekey by location
KStream<String, SensorReading> temperatureByLocation = sensorReadings
    .filter((key, reading) -> reading.getSensorType() == SensorType.TEMPERATURE)
    .selectKey((key, reading) -> reading.getLocation());

KStream<String, SensorReading> humidityByLocation = sensorReadings
    .filter((key, reading) -> reading.getSensorType() == SensorType.HUMIDITY)
    .selectKey((key, reading) -> reading.getLocation());

// Join temperature and humidity readings within a 2-minute window
KStream<String, String> comfortAnalysis = temperatureByLocation
    .join(humidityByLocation,
          (tempReading, humidityReading) -> {
              double temp = tempReading.getValue();
              double humidity = humidityReading.getValue();
              
              String comfort;
              if (temp >= 20 && temp <= 26 && humidity >= 40 && humidity <= 60) {
                  comfort = "COMFORTABLE";
              } else if (temp < 16 || temp > 30) {
                  comfort = "TEMPERATURE_ISSUE";
              } else if (humidity < 25 || humidity > 75) {
                  comfort = "HUMIDITY_ISSUE";
              } else {
                  comfort = "MODERATE";
              }
              
              return String.format("Location: %s | Temp: %.1f°C | Humidity: %.1f%% | Comfort: %s | Time: %s",
                                 tempReading.getLocation(), temp, humidity, comfort, 
                                 tempReading.getTimestamp());
          },
          JoinWindows.of(Duration.ofMinutes(2)));

// Send comfort analysis to topic
comfortAnalysis.to("exercise4-comfort-analysis", 
    Produced.with(Serdes.String(), Serdes.String()));
```

## Task 4.2: Environmental Alerts Join

Join air quality and motion sensor readings to detect potential environmental issues when air quality is poor AND there's high activity (indicating people are present).

```java
// Split streams by sensor type and rekey by location
KStream<String, SensorReading> airQualityByLocation = sensorReadings
    .filter((key, reading) -> reading.getSensorType() == SensorType.AIR_QUALITY)
    .selectKey((key, reading) -> reading.getLocation());

KStream<String, SensorReading> motionByLocation = sensorReadings
    .filter((key, reading) -> reading.getSensorType() == SensorType.MOTION)
    .selectKey((key, reading) -> reading.getLocation());

// Join air quality and motion readings within a 1-minute window
KStream<String, String> environmentalAlerts = airQualityByLocation
    .join(motionByLocation,
          (airReading, motionReading) -> {
              double airQuality = airReading.getValue();
              double motion = motionReading.getValue();
              
              // Create alert if air quality is poor AND there's motion (people present)
              if (airQuality > 100 && motion > 0.5) {
                  return String.format("🚨 ENVIRONMENTAL ALERT | Location: %s | Air Quality: %.1f ppm (Poor) | Motion Detected: %.1f | Time: %s",
                                     airReading.getLocation(), airQuality, motion, airReading.getTimestamp());
              }
              return null; // No alert needed
          },
          JoinWindows.of(Duration.ofMinutes(1)))
    .filter((key, alert) -> alert != null); // Only keep actual alerts

// Send environmental alerts to topic
environmentalAlerts.to("exercise4-environmental-alerts", 
    Produced.with(Serdes.String(), Serdes.String()));
```

## Complete Solution

Add this to your `SensorStreamTopology.java`:

```java
// Import required classes
import org.apache.kafka.streams.kstream.JoinWindows;
import java.time.Duration;

// Task 4.1: Temperature-Humidity Comfort Analysis
// Split streams by sensor type and rekey by location
KStream<String, SensorReading> temperatureByLocation = sensorReadings
    .filter((key, reading) -> reading.getSensorType() == SensorType.TEMPERATURE)
    .selectKey((key, reading) -> reading.getLocation());

KStream<String, SensorReading> humidityByLocation = sensorReadings
    .filter((key, reading) -> reading.getSensorType() == SensorType.HUMIDITY)
    .selectKey((key, reading) -> reading.getLocation());

// Join temperature and humidity readings within a 2-minute window
KStream<String, String> comfortAnalysis = temperatureByLocation
    .join(humidityByLocation,
          (tempReading, humidityReading) -> {
              double temp = tempReading.getValue();
              double humidity = humidityReading.getValue();
              
              String comfort;
              if (temp >= 20 && temp <= 26 && humidity >= 40 && humidity <= 60) {
                  comfort = "COMFORTABLE";
              } else if (temp < 16 || temp > 30) {
                  comfort = "TEMPERATURE_ISSUE";
              } else if (humidity < 25 || humidity > 75) {
                  comfort = "HUMIDITY_ISSUE";
              } else {
                  comfort = "MODERATE";
              }
              
              return String.format("Location: %s | Temp: %.1f°C | Humidity: %.1f%% | Comfort: %s | Time: %s",
                                 tempReading.getLocation(), temp, humidity, comfort, 
                                 tempReading.getTimestamp());
          },
          JoinWindows.of(Duration.ofMinutes(2)));

// Task 4.2: Environmental Alerts Join
// Split streams by sensor type and rekey by location
KStream<String, SensorReading> airQualityByLocation = sensorReadings
    .filter((key, reading) -> reading.getSensorType() == SensorType.AIR_QUALITY)
    .selectKey((key, reading) -> reading.getLocation());

KStream<String, SensorReading> motionByLocation = sensorReadings
    .filter((key, reading) -> reading.getSensorType() == SensorType.MOTION)
    .selectKey((key, reading) -> reading.getLocation());

// Join air quality and motion readings within a 1-minute window
KStream<String, String> environmentalAlerts = airQualityByLocation
    .join(motionByLocation,
          (airReading, motionReading) -> {
              double airQuality = airReading.getValue();
              double motion = motionReading.getValue();
              
              // Create alert if air quality is poor AND there's motion (people present)
              if (airQuality > 100 && motion > 0.5) {
                  return String.format("🚨 ENVIRONMENTAL ALERT | Location: %s | Air Quality: %.1f ppm (Poor) | Motion Detected: %.1f | Time: %s",
                                     airReading.getLocation(), airQuality, motion, airReading.getTimestamp());
              }
              return null; // No alert needed
          },
          JoinWindows.of(Duration.ofMinutes(1)))
    .filter((key, alert) -> alert != null); // Only keep actual alerts

// Send results to topics for viewing in AKHQ
comfortAnalysis.to("exercise4-comfort-analysis", 
    Produced.with(Serdes.String(), Serdes.String()));

environmentalAlerts.to("exercise4-environmental-alerts", 
    Produced.with(Serdes.String(), Serdes.String()));

// Also print results to console
comfortAnalysis.foreach((location, analysis) -> 
    System.out.println("🏠 Comfort: " + analysis));

environmentalAlerts.foreach((location, alert) -> 
    System.out.println("🚨 Alert: " + alert));
```

## Key Learning Points

- **Stream-stream joins** correlate events from multiple streams within time windows
- **Re-keying with `.selectKey()`** ensures join compatibility - both streams must have the same key
- **Join windows** (`JoinWindows.of()`) define how long to wait for matching records
- **Inner joins** only emit results when both sides have matching records within the window
- **Time semantics** are crucial - late-arriving data outside the window won't be joined
- **Conditional logic** in join value mappers allows for complex event correlation
- **Filtering joined results** enables pattern-based alerting and monitoring
- **Multiple join patterns** can be implemented in the same topology for different use cases