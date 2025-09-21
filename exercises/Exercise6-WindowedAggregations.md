# Exercise 6: Windowed Aggregations


Learn how to use windowed aggregations to analyze sensor data over time intervals, with results output to dedicated topics for observation in AKHQ.

## Objective

Create windowed aggregations to:
1. Track sensor activity in time windows → `exercise6-activity-windows` topic
2. Calculate hourly temperature averages → `exercise6-hourly-temp-averages` topic
3. Detect peak activity periods using session windows → `exercise6-peak-activity` topic

## Tasks

### Task 6.1: Tumbling Window Activity Count

Count sensor readings in 1-minute tumbling windows to detect activity patterns and output to the `exercise6-activity-windows` topic.

**Hint:** Use `.windowedBy(TimeWindows.of(Duration.ofMinutes(1)))` for time-based aggregations.

### Task 6.2: Hopping Window Temperature Averages

Calculate temperature averages using 1-hour hopping windows (advancing every 15 minutes) and output to the `exercise6-hourly-temp-averages` topic.

**Hint:** Use `.windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofHours(1)).advanceBy(Duration.ofMinutes(15)))` for overlapping windows.

### Task 6.3: Session Window Peak Activity Detection

Detect periods of high sensor activity using session windows (group activity bursts separated by 30-second gaps) and output to the `exercise6-peak-activity` topic.

**Hint:** Use `.windowedBy(SessionWindows.ofInactivityGapWithNoGrace(Duration.ofSeconds(30)))` for session-based aggregations.

## Need Help?

If you get stuck, check the complete solutions in **[Exercise6-Solution.md](solutions/Exercise6-Solution.md)**.

## Testing Your Solution

1. Start the sensor producer and streams application
2. **Open AKHQ (http://localhost:8080) and verify your windowed aggregation results:**
   - Navigate to Topics and look for the new exercise topics:
     - `exercise6-activity-windows` - Shows sensor activity counts in 1-minute windows
     - `exercise6-hourly-temp-averages` - Shows temperature averages in overlapping hourly windows
     - `exercise6-peak-activity` - Shows session-based activity bursts
   - Watch how window results change over time
   - Notice the different behavior between tumbling, hopping, and session windows
3. Watch for windowed aggregation updates in the console output
4. Try stopping/starting the producer to see how session windows handle gaps
5. Observe how different window types provide different insights into the same data

## What You Learned

- Working with tumbling windows for non-overlapping time periods
- Using hopping windows for overlapping time analysis
- Implementing session windows for activity burst detection
- Understanding window semantics and event-time processing
- Comparing different windowing strategies for time-series analysis

## Next Steps

🎉 **Workshop Complete!** You've successfully implemented all core Kafka Streams patterns:

1. ✅ **Filtering** - Selected specific sensor data
2. ✅ **Transformations** - Modified and enriched data  
3. ✅ **Aggregations** - Calculated statistics and counts
4. ✅ **Stream-Stream Joins** - Correlated multiple event streams
5. ✅ **Stream-Table Joins** - Enriched streams with reference data
6. ✅ **Windowed Aggregations** - Analyzed data over time periods

### Next Steps for Production

- **Error Handling**: Add dead letter queues for failed processing
- **Serialization**: Implement proper Avro/JSON schema management
- **Monitoring**: Set up metrics and alerting for stream health
- **State Management**: Understand state store configuration and recovery
- **Scaling**: Plan partitioning strategies for high throughput
- **Testing**: Expand unit tests with TopologyTestDriver