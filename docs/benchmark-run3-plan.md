# Benchmark run 3: plan, fixed before any result was seen

Runs 1 and 2 showed no gain for ANODE or HR-Pro. The likely reason: all
containers share one machine, so reading a block from another node costs almost
nothing, and where blocks are placed cannot matter. ANODE and HR-Pro are
placement policies; their whole idea rests on remote reads being expensive.

Changes for run 3 (and nothing else):

1. **Network cap.** Each worker's outgoing bandwidth is limited with a `tc`
   token bucket (`--net-mbit`). The cap is the same for every policy.
2. **Three caps, all reported:** no cap, 100 Mbit/s and 25 Mbit/s, each on its
   own GitHub runner. Whatever the results are, all three go in the README.
3. **More data, so a job runs in several waves of map tasks** (as real big-data
   jobs do): WordCount 512 MB (32 blocks), TeraSort 4 million rows.

Everything else (nodes, CPU limits, overload, policies, 4 repetitions, how
times are measured) is unchanged from run 2. The policies' code is unchanged.
