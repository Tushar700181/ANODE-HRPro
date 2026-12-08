#!/usr/bin/env bash
# End-to-end check of the lightweight Docker cluster (docker/docker-compose.yml).
#
#  1. Waits until HDFS has 2 live DataNodes and YARN has 2 NodeManagers.
#  2. Uploads the same 16-block file twice:
#       - with default HDFS placement
#       - with ANODE weights (worker1 is slow, so it should get far fewer blocks)
#     and prints how many blocks landed on each worker.
#  3. Runs a real MapReduce WordCount job on YARN.
#
# Usage: ./scripts/smoke_test.sh        (cluster must already be up)
set -euo pipefail

M="docker exec hadoop-master"
BLOCKS=16

step() { printf '\n\033[1m== %s\033[0m\n' "$*"; }

step "Waiting for the cluster"
for i in $(seq 1 60); do
  dn=$($M hdfs dfsadmin -report 2>/dev/null | sed -n 's/^Live datanodes (\([0-9]*\)).*/\1/p' || true)
  nm=$($M yarn node -list 2>/dev/null | grep -c RUNNING || true)
  echo "  live DataNodes: ${dn:-0}/2   running NodeManagers: ${nm:-0}/2"
  if [ "${dn:-0}" -ge 2 ] && [ "${nm:-0}" -ge 2 ]; then break; fi
  if [ "$i" -eq 60 ]; then echo "Cluster did not come up"; exit 1; fi
  sleep 5
done
$M hdfs dfsadmin -safemode wait >/dev/null

step "Making a ${BLOCKS}-block input file (${BLOCKS} x 4 MB)"
$M bash -c "cd /tmp && rm -f corpus.txt && while [ \$(stat -c%s corpus.txt 2>/dev/null || echo 0) -lt $((BLOCKS * 4 * 1024 * 1024 - 65536)) ]; do cat /opt/hadoop/LICENSE.txt /opt/hadoop/NOTICE.txt /opt/hadoop/README.txt >> corpus.txt; done; ls -lh corpus.txt"
$M hdfs dfs -rm -r -f -skipTrash /anode-demo >/dev/null 2>&1 || true

count_blocks() {  # prints "worker1=N worker2=M" for the first replica of each block
  $M hdfs fsck "$1" -files -blocks -locations 2>/dev/null \
    | grep -o 'DatanodeInfoWithStorage\[[0-9.]*' \
    | sed 's/.*\[//' > /tmp/anode_ips.txt || true
  for w in hadoop-worker1 hadoop-worker2; do
    ip=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$w")
    printf '%s=%s ' "${w#hadoop-}" "$(grep -cx "$ip" /tmp/anode_ips.txt || true)"
  done
  echo
}

upload() {  # upload <hdfs dir>
  $M hdfs dfs -mkdir -p "$1"
  $M hdfs dfs -D dfs.blocksize=4m -D dfs.replication=1 -put -f /tmp/corpus.txt "$1/part-0"
}

step "1) Default HDFS placement"
$M bash -c 'echo default > /home/hadoop/wordcount.xml'
upload /anode-demo/vanilla/wordcount
VAN=$(count_blocks /anode-demo/vanilla/wordcount)
echo "  blocks per node: $VAN"

step "2) ANODE placement (worker1 capacity 0.25, worker2 capacity 1.0)"
# The policy keeps per-workload block counters and resets them when it sees a
# different workload. Touch a tiny "sleep" file first so a re-run starts fresh.
$M bash -c "printf 'hadoop-worker1:1.0,hadoop-worker2:0.5\n1\n' > /home/hadoop/sleep.xml; head -c 1024 /tmp/corpus.txt > /tmp/tiny.txt"
$M hdfs dfs -mkdir -p /anode-demo/reset/sleep
$M hdfs dfs -D dfs.replication=1 -put -f /tmp/tiny.txt /anode-demo/reset/sleep/part-0
$M bash -c "printf 'hadoop-worker1:0.25,hadoop-worker2:1.0\n$BLOCKS\n' > /home/hadoop/wordcount.xml"
upload /anode-demo/anode/wordcount
ANO=$(count_blocks /anode-demo/anode/wordcount)
echo "  blocks per node: $ANO"
echo "  expected quota:  worker1=$(( (BLOCKS * 25 + 62) / 125 )) worker2=$(( BLOCKS - (BLOCKS * 25 + 62) / 125 ))   (round(0.25 / 1.25 x $BLOCKS) for worker1)"
docker logs --tail 400 hadoop-master 2>&1 | grep -E 'ANODE: +hadoop-worker[0-9] +Pi=' | tail -2 | sed 's/^/  namenode log: /' || true

w1=$(echo "$ANO" | sed -n 's/.*worker1=\([0-9]*\).*/\1/p')
w2=$(echo "$ANO" | sed -n 's/.*worker2=\([0-9]*\).*/\1/p')
want1=$(( (BLOCKS * 25 + 62) / 125 ))
if [ "${w1:-x}" != "$want1" ] || [ "${w2:-x}" != "$(( BLOCKS - want1 ))" ]; then
  echo "FAIL: ANODE placement did not match the block quotas"; exit 1
fi

step "3) WordCount on YARN"
$M bash -c 'yarn jar /opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.1.jar \
  wordcount /anode-demo/anode/wordcount /anode-demo/out 2>&1 | grep -E "Job job_|completed successfully|Launched map tasks|Data-local map tasks|Total time spent by all map"'
$M bash -c 'hdfs dfs -cat /anode-demo/out/part-r-00000 | sort -k2 -nr | head -5' | sed 's/^/  top word: /'

step "PASS"
echo "  default placement: $VAN"
echo "  ANODE placement:   $ANO"
