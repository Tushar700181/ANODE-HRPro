# Benchmark run 4: plan, fixed before any result was seen

Run 3 found that ANODE made TeraSort much slower on a capped network (57–73%
at 25 Mbit/s). Our explanation: the policy picks a target node for *every*
block, including the blocks a map or reduce task writes, so most task output
crosses the network. Default HDFS keeps the first copy on the writing node.

Run 4 tests that explanation and one lighter HR-Pro. Nothing else changes.

## New policies

| Policy | Placement | YARN task slots |
|---|---|---|
| `anode-local` | ANODE quotas, but a block written by a datanode stays on it while that node has quota left (or every quota is used up) | unchanged |
| `hrpro-local` | Same as `anode-local`, with HR-Pro v2 capacities `E = C · max(0.2, 1 − R)` from the live risk check | **unchanged** (v1 evicted, v2 cut slots; both hurt) |

The switch is a third line, `local`, in the per-workload weights file, read by
`PerformanceAwareBlockPlacementPolicy.java`. Without it the policy behaves
exactly as in run 3.

## Set-up (same as run 3)

- Policies compared: `default`, `anode`, `anode-local`, `hrpro-local`
- Network caps: 100 Mbit/s and 25 Mbit/s (each on its own GitHub runner)
- Scenarios: slow node; slow node + overloaded node
- Jobs: WordCount 512 MB, TeraSort 400 MB; 4 repetitions, rotating order

## What would count as success

- `anode-local` no slower than `default` on TeraSort (within noise) while keeping
  ANODE's WordCount gain at 25 Mbit/s.
- `hrpro-local` faster than `anode-local` in the overload scenario by more than
  the run-to-run noise.

Every number goes into the README, whichever way it comes out.
