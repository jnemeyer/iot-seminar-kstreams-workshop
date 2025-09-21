# Exercise 3: Aggregations


Learn how to aggregate sensor data using basic (non-windowed) aggregation operations to calculate counts, averages, and reductions, with results output to dedicated topics for observation in AKHQ.

## Objective

Create aggregations to:
1. Count readings per sensor type → `exercise3-sensor-counts` topic
2. Calculate average temperature by location → `exercise3-temp-averages` topic  
3. Find maximum temperature per location using reduce → `exercise3-max-temperatures` topic

## Tasks

### Task 3.1: Count by Sensor Type

Count how many readings we receive for each sensor type.

**Hint:** Use `.groupBy()` to partition by sensor type, then `.count()` to aggregate.

### Task 3.2: Average Temperature by Location

Calculate the average temperature for each location and output to the `exercise3-temp-averages` topic.

**Hint:** Use `.aggregate()` with a simple string format to track sum and count.

### Task 3.3: Maximum Temperature using Reduce

Find the maximum temperature for each location using the `.reduce()` operation and output to the `exercise3-max-temperatures` topic.

**Hint:** Filter for temperature readings first, then use `.groupBy()` and `.reduce()` to find the maximum value.

## Need Help?

If you get stuck, check the complete solutions in **[Exercise3-Solution.md](solutions/Exercise3-Solution.md)**.

## Testing Your Solution

1. Start the sensor producer and streams application
2. **Open AKHQ (http://localhost:8080) and verify your aggregation results:**
   - Navigate to Topics and look for the new exercise topics:
     - `exercise3-sensor-counts` - Shows count of readings per sensor type (TEMPERATURE, HUMIDITY, etc.)
     - `exercise3-temp-averages` - Shows running average temperature per location
     - `exercise3-max-temperatures` - Shows maximum temperature recorded per location
   - Watch how counts increase over time as new data arrives
   - Notice how temperature averages and maximums change as new readings come in
3. Watch for aggregation updates in the console output
4. Try generating varied temperature data to see how maximums are updated
5. Compare aggregation results across different locations and sensor types

## What You Learned

- Using `.groupBy()` to partition data streams
- Creating counts with `.count()`
- Building custom aggregations with `.aggregate()`
- Using `.reduce()` for finding maximum/minimum values
- Understanding KTable vs KStream semantics

## Next Steps

Continue to [Exercise 4: Joins](Exercise4-Joins.md) to learn about combining multiple data streams.