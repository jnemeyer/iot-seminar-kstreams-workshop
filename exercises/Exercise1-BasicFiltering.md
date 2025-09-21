# Exercise 1: Basic Filtering


In this exercise, you'll learn how to filter sensor data streams based on different criteria and output the results to Kafka topics where you can observe them in AKHQ.

## Objective

Filter incoming sensor readings to:
1. Show only temperature sensors → `exercise1-temperature` topic
2. Filter sensors from a specific location → `exercise1-building-a` topic
3. Filter sensors with low battery warnings → `exercise1-low-battery` topic

## Tasks

### Task 1.1: Filter by Sensor Type

Filter the stream to show only temperature readings.

**Hint:** Use the `.filter()` operation and check `reading.getSensorType()`, then output to the `exercise1-temperature` topic.

### Task 1.2: Filter by Location

Filter readings to show only sensors from "building-A" locations.

**Hint:** Use `reading.getLocation().contains("building-A")` and output to the `exercise1-building-a` topic.

### Task 1.3: Filter Low Battery Sensors

Create an alert stream for sensors with low battery levels.

**Hint:** Use the `reading.hasLowBattery()` method and output to the `exercise1-low-battery` topic.

## Need Help?

If you get stuck, check the complete solutions in **[Exercise1-Solution.md](solutions/Exercise1-Solution.md)**.

## Testing Your Solution

1. Start the sensor producer
2. Run your streams application  
3. Check the console output for filtered messages
4. **Open AKHQ (http://localhost:8080) and verify your filtered results:**
   - Navigate to Topics and look for the new exercise topics:
     - `exercise1-temperature` - Should contain only temperature sensor readings
     - `exercise1-building-a` - Should contain only readings from building-A locations  
     - `exercise1-low-battery` - Should contain sensors with low battery warnings
   - Click on each topic to view the messages and verify your filtering logic
5. Compare the original `sensor-readings` topic with your filtered topics

## What You Learned

- How to use `.filter()` to select specific records
- Working with predicate functions `(key, value) -> boolean`
- Accessing fields from your data model
- Creating multiple filtered streams from one source

## Next Steps

Continue to [Exercise 2: Transformations](Exercise2-Transformations.md) to learn about modifying data as it flows through your streams.