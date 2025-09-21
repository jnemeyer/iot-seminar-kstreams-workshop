# Exercise 2: Transformations


Learn how to transform and enrich sensor data as it flows through Kafka Streams and output results to dedicated topics for observation in AKHQ.

## Objective

Transform sensor readings to:
1. Convert temperature from Celsius to Fahrenheit → `exercise2-temperature-f` topic
2. Normalize all sensor values to 0-100 scale → `exercise2-normalized` topic  
3. Create enriched data with processing metadata → `exercise2-enriched` topic

## Tasks

### Task 2.1: Temperature Unit Conversion

Convert temperature readings from Celsius to Fahrenheit and create `ProcessedReading` objects.

**Formula:** `°F = °C × 9/5 + 32`

**Hint:** Use `.map()` to transform readings and create `ProcessedReading` objects.

### Task 2.2: Normalize Sensor Values

Transform all sensor readings to normalize values to 0-100 scale and output to the `exercise2-normalized` topic.

**Hint:** Use `(value - min) / (max - min) * 100` where min/max come from sensor type ranges

### Task 2.3: Add Processing Metadata

Add processing timestamps and enrichment metadata to all readings and output to the `exercise2-enriched` topic.

**Hint:** Use `Instant.now()` for processing timestamp and add contextual metadata based on sensor type.

## Need Help?

If you get stuck, check the complete solutions in **[Exercise2-Solution.md](solutions/Exercise2-Solution.md)**.

## Testing Your Solution

1. Start the sensor producer and streams application
2. **Open AKHQ (http://localhost:8080) and verify your transformation results:**
   - Navigate to Topics and look for the new exercise topics:
     - `exercise2-temperature-f` - Temperature readings converted to Fahrenheit
     - `exercise2-normalized` - All sensor readings normalized to 0-100% scale
     - `exercise2-enriched` - Readings with contextual enrichment metadata
   - Click on each topic to view the `ProcessedReading` objects with their transformations
   - Compare the `originalValue` vs `processedValue` fields to see your transformations
3. Watch console output for transformation logs
4. Notice how the same sensor reading can be processed multiple ways simultaneously

## What You Learned

- Using `.map()` to transform data structures
- Creating new objects with `KeyValue.pair()`
- Conditional processing with switch statements
- Publishing to output topics with `.to()`
- Working with the `ProcessedReading` model

## Next Steps

Continue to [Exercise 3: Aggregations](Exercise3-Aggregations.md) to learn about calculating averages and counts.