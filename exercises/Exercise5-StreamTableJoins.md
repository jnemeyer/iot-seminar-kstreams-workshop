# Exercise 5: Stream-Table Joins


Learn how to join sensor data streams with relatively static reference data (tables) to enrich your real-time processing with configuration and metadata.

## Objective

Implement stream-table joins to:
1. Enrich sensor readings with configuration data → `exercise5-enriched-readings` topic
2. Apply dynamic thresholds from configuration → `exercise5-threshold-alerts` topic
3. Understand the difference between stream-stream and stream-table joins

## Background

Unlike stream-stream joins that correlate events happening at similar times, stream-table joins are used to enrich streaming events with reference data that changes infrequently. The table represents the latest state for each key, while the stream represents continuous events.

## Setup: Configuration Data

First, we'll manually add some sensor configuration data to the `sensor-config` topic using AKHQ:

1. Open AKHQ at http://localhost:8080
2. Navigate to Topics → `sensor-config`  
3. Click "Produce to topic"
4. Add these configuration records:

**Record 1:**
- Key: `temp-001`
- Value:
```json
{
  "sensorId": "temp-001",
  "alertThreshold": 28.0,
  "owner": "facilities-team",
  "calibrationOffset": 0.5,
  "location": "building-A-floor-2"
}
```

**Record 2:**
- Key: `humidity-001` 
- Value:
```json
{
  "sensorId": "humidity-001",
  "alertThreshold": 75.0,
  "owner": "hvac-team",
  "calibrationOffset": -2.0,
  "location": "building-A-floor-2"
}
```

**Record 3:**
- Key: `air-001`
- Value:
```json
{
  "sensorId": "air-001", 
  "alertThreshold": 150.0,
  "owner": "safety-team",
  "calibrationOffset": 0.0,
  "location": "warehouse-zone-1"
}
```

## Tasks

### Task 5.1: Basic Stream-Table Join

Join sensor readings with configuration data to create enriched readings that include sensor metadata.

**Hint:** 
- Create a KTable from the `sensor-config` topic
- Use `.leftJoin()` to handle sensors without configuration
- Re-key the sensor stream by `sensorId` to match the config table key

### Task 5.2: Dynamic Threshold Alerts

Use the configuration data to apply dynamic alert thresholds - each sensor can have its own threshold value.

**Hint:**
- After joining with config, check if the calibrated sensor value exceeds the configured threshold
- Only output alerts when threshold is exceeded
- Include both the reading and config information in the alert

## Need Help?

If you get stuck, check the complete solutions in **[Exercise5-Solution.md](solutions/Exercise5-Solution.md)**.

## Testing Your Solution

1. **Add configuration data** using the setup instructions above
2. Start the sensor producer and streams application
3. **Open AKHQ (http://localhost:8080) and verify your results:**
   - Navigate to Topics and look for:
     - `exercise5-enriched-readings` - Should show sensor readings enriched with configuration data
     - `exercise5-threshold-alerts` - Should show alerts only when sensors exceed their configured thresholds
   - Notice that only sensors with configuration data appear in enriched readings
   - Alerts should be rare and only appear when thresholds are actually exceeded
4. **Experiment with configuration:**
   - Try lowering a threshold value (e.g., set temp-001 threshold to 20.0) and observe more alerts
   - Add configuration for more sensors and see them appear in enriched readings
   - Remove a configuration record and see it disappear from enriched readings

## What You Learned

- **Stream-table joins** for enriching streams with reference data
- **KTable semantics** - represents the latest state for each key
- **Left joins** to handle missing reference data gracefully
- **Re-keying streams** to match table keys for join compatibility
- **Dynamic configuration** patterns in stream processing
- **Difference between KStream and KTable** - event streams vs. evolving state

## Next Steps

Continue to [Exercise 6: Windowed Aggregations](Exercise6-WindowedAggregations.md) to learn about time-based window operations.

### Next Steps for Production

- **Error Handling**: Add dead letter queues for failed processing
- **Serialization**: Implement proper Avro/JSON schema management
- **Monitoring**: Set up metrics and alerting for stream health
- **State Management**: Understand state store configuration and recovery
- **Scaling**: Plan partitioning strategies for high throughput
- **Testing**: Expand unit tests with TopologyTestDriver