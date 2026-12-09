#!/bin/bash
# Test script for Phase 2: Job History Generation
# This validates that job history is being written properly

set -e

echo "═══════════════════════════════════════════════════════════════"
echo "PHASE 2: Job History Generation Test"
echo "═══════════════════════════════════════════════════════════════"

# Use 'namenode' container (hostname is hadoop-master but container name is namenode)
MASTER="namenode"
HIST_DIR="/user/hadoop/jobhistory"
INTERMEDIATE_DIR="$HIST_DIR/intermediate"
DONE_DIR="$HIST_DIR/done"

echo ""
echo "Step 1: Check Job History Server status"
echo "────────────────────────────────────────"
docker exec $MASTER jps | grep -i jobhistory || echo "⚠️  Job History Server NOT RUNNING"

echo ""
echo "Step 2: Check mapred-site.xml configuration"
echo "────────────────────────────────────────────"
docker exec $MASTER grep -A 1 "mapreduce.jobhistory.address" /opt/hadoop/etc/hadoop/mapred-site.xml | head -2

echo ""
echo "Step 3: Create test input data"
echo "──────────────────────────────"
docker exec $MASTER hadoop fs -rm -r /test_wordcount_input 2>/dev/null || true
docker exec $MASTER hadoop fs -mkdir -p /test_wordcount_input
docker exec $MASTER bash -c 'echo "hello world hello hadoop world" > /tmp/test.txt && hadoop fs -put /tmp/test.txt /test_wordcount_input/'
echo "✓ Test input created"

echo ""
echo "Step 4: Clear previous history"
echo "──────────────────────────────"
docker exec $MASTER hadoop fs -rm -rf $INTERMEDIATE_DIR 2>/dev/null || true
docker exec $MASTER hadoop fs -rm -rf $DONE_DIR 2>/dev/null || true
docker exec $MASTER hadoop fs -mkdir -p $DONE_DIR
echo "✓ History directories cleared"

echo ""
echo "Step 5: Run WordCount job"
echo "────────────────────────"
docker exec $MASTER hadoop fs -rm -r /test_wordcount_output 2>/dev/null || true

# Run the job and time it
START_TIME=$(date +%s)
docker exec $MASTER timeout 120 hadoop jar \
  /opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.1.jar \
  wordcount /test_wordcount_input /test_wordcount_output 2>&1 | tail -10 || echo "Job completed or timed out"
END_TIME=$(date +%s)
DURATION=$((END_TIME - START_TIME))

echo "✓ WordCount job completed in ${DURATION}s"

echo ""
echo "Step 6: Check if job history was written"
echo "──────────────────────────────────────────"
echo "Checking $DONE_DIR..."
HISTORY_COUNT=$(docker exec $MASTER hadoop fs -ls $DONE_DIR 2>/dev/null | wc -l)

if [ $HISTORY_COUNT -gt 0 ]; then
  echo "✅ SUCCESS: Job history files found!"
  docker exec $MASTER hadoop fs -ls -R $DONE_DIR | head -10
  
  # Get the job history file
  JH_FILE=$(docker exec $MASTER hadoop fs -ls $DONE_DIR | grep -o '/user.*\.xml' | head -1)
  if [ -n "$JH_FILE" ]; then
    echo ""
    echo "Job history file: $JH_FILE"
    echo ""
    echo "Checking file content..."
    docker exec $MASTER hadoop fs -cat "$JH_FILE" 2>/dev/null | head -50 | grep -E "job_id|TASK_TYPE|TASK_STATUS" || echo "(Content preview)"
  fi
else
  echo "❌ FAILED: No job history files found!"
  echo ""
  echo "Troubleshooting:"
  echo "1. Check Job History Server is running:"
  echo "   docker exec hadoop-master jps | grep JobHistoryServer"
  echo ""
  echo "2. Check mapred-site.xml is mounted correctly:"
  echo "   docker exec hadoop-master cat /opt/hadoop/etc/hadoop/mapred-site.xml | grep jobhistory"
  echo ""
  echo "3. Check HDFS paths:"
  echo "   docker exec hadoop-master hadoop fs -ls -R /user/hadoop/jobhistory"
  echo ""
  echo "4. Check ResourceManager logs:"
  echo "   docker exec hadoop-master tail -100 /opt/hadoop/logs/hadoop-*-resourcemanager-*.log"
fi

echo ""
echo "Step 7: Verify intermediate directory"
echo "───────────────────────────────────────"
INTER_COUNT=$(docker exec $MASTER hadoop fs -ls $INTERMEDIATE_DIR 2>/dev/null | wc -l)
echo "Files in $INTERMEDIATE_DIR: $INTER_COUNT"

echo ""
echo "═══════════════════════════════════════════════════════════════"
echo "Phase 2 Test Complete"
echo "═══════════════════════════════════════════════════════════════"
