# Exercise 4: Stream-Stream Joins


Learn how to join multiple sensor data streams together using time windows, with results output to dedicated topics for observation in AKHQ.

## Objective

Implement stream-stream joins to:
1. Create location-based comfort analysis by joining temperature and humidity → `exercise4-comfort-analysis` topic
2. Detect environmental alerts by joining air quality and motion data → `exercise4-environmental-alerts` topic
3. Understand time window semantics in stream joins


## Tasks

### Task 4.1: Temperature-Humidity Comfort Analysis

Join temperature and humidity readings from the same location to calculate comfort index and output to the `exercise4-comfort-analysis` topic.

**Hint:** Use `.selectKey()` to re-key both streams by location, then `.join()` with a time window.

### Task 4.2: Environmental Alerts Join

Join air quality and motion sensor readings to detect potential environmental issues when air quality is poor AND there's high activity (indicating people are present).

Output results to the `exercise4-environmental-alerts` topic.

**Hint:** Filter for AIR_QUALITY and MOTION sensors, join them by location, and create alerts when air quality > 100 ppm AND motion > 0.5.

## Need Help?

If you get stuck, check the complete solutions in **[Exercise4-Solution.md](solutions/Exercise4-Solution.md)**.

## Testing Your Solution

1. Start the sensor producer and streams application
2. **Open AKHQ (http://localhost:8080) and verify your join results:**
   - Navigate to Topics and look for the new exercise topics:
     - `exercise4-comfort-analysis` - Shows comfort analysis when temperature and humidity readings are joined
     - `exercise4-environmental-alerts` - Shows alerts when air quality and motion readings indicate potential issues
   - Watch for comfort analysis messages that combine temperature and humidity data
   - Look for environmental alerts that only appear when both air quality is poor AND motion is detected
3. Watch console output for join results
4. **Understand join timing:**
   - Joins only happen when both sensor types have data for the same location within the time window
   - Try observing different locations - some may have more frequent joins than others
5. **Experiment with join windows:**
   - Notice what happens if you stop the producer briefly and restart it
   - Observe how the time window affects which readings get joined together

## What You Learned

- **Stream-stream joins** for correlating events from multiple data streams
- **Time windows** (`JoinWindows.of()`) for controlling join behavior
- **Re-keying streams** with `.selectKey()` to ensure join compatibility
- **Join semantics** - only matching records within the time window produce results
- **Event correlation** patterns for real-time data processing

## Next Steps

Continue to [Exercise 5: Stream-Table Joins](Exercise5-StreamTableJoins.md) to learn about joining streams with reference data.