import avro.datafile
import avro.io

file_path = "job_1774440658222_0004-1774443863683-hadoop-word+count-1774445894198-270-1-SUCCEEDED-root.default-1774443875203.jhist"

reader = avro.datafile.DataFileReader(open(file_path, "rb"), avro.io.DatumReader())

tasks = {}

for event in reader:
    etype = event["type"]

    # Capture start time
    if etype == "MAP_ATTEMPT_STARTED":
        e = event["event"]
        task_id = e["taskid"]
        tasks[task_id] = {
            "start": e["startTime"],
            "node": e["trackerName"]
        }

    # Capture finish time + counters
    elif etype == "MAP_ATTEMPT_FINISHED":
        e = event["event"]
        task_id = e["taskid"]

        if task_id in tasks:
            tasks[task_id]["finish"] = e["finishTime"]
            tasks[task_id]["node"] = e["hostname"]

            # Extract HDFS_BYTES_READ
            counters = e["counters"]["groups"]
            bytes_read = 0

            for group in counters:
                for c in group["counts"]:
                    if c["name"] == "HDFS_BYTES_READ":
                        bytes_read = c["value"]

            tasks[task_id]["bytes"] = bytes_read

reader.close()

# Print sample
count = 0
for t, v in tasks.items():
    if "finish" in v:
        exec_time = v["finish"] - v["start"]
        print(t, v["node"], exec_time, v["bytes"])
        count += 1
    if count == 10:
        break
