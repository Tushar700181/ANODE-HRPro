# HR-Pro: Hybrid-Reactive Proactive Load Balancer - Thesis Extension Report

**Submitted by**: Tushar Venkat Challa (123AD0024), M. A. Jawad Ali Khan (123AD0046)

**Date**: April 7, 2026

---

## Summary

HR-Pro extends ANODE with **4 key improvements**:

1. **Real-Time Kernel Telemetry** — Live /proc polling (pre-flight risk detection)
2. **Workload-Type Awareness** — Dynamic α/β weighting (CPU vs I/O profiles)
3. **Cross-Layer HDFS+YARN Eviction** — Synchronized dual control
4. **Deterministic Block Ceiling** — Btotal quota math (eliminates data clumping)

---

## Test Results

### Test 1: ANODE vs Vanilla (Worker 1 @ 50% CPU)
- **Average improvement**: 19.4% (target: 25%)
- **Best**: KMeans +29.5% (70s → 49s)
- **Outlier**: Sleep +2.6% (synthetic benchmark, not placement-sensitive)

### Test 2: HR-Pro vs ANODE (Worker 1 @ 50% + Worker 3 Sabotaged)
- **Average improvement**: 10.4%
- **Best**: WordCount +19.4% (133s → 107s) — cross-layer eviction
- **Key insight**: TeraSort +9.2% — same stress, I/O profile keeps Worker 3 healthy

---

## Combined Pipeline: ~30% Total Improvement

**Vanilla → ANODE → HR-Pro**: 30% net gain over default Hadoop

---

## Key Algorithm Components

```
PRE-FLIGHT: synchronizeClusterState(workloadProfile, payloadSize)
  → Fetch live R-value: R = α·Rc + β·Rm + γ·Rio
  → If R > 0.30: evict node (weight=0.0, vCores=0)
  → Else: preserve NDT history
  → Write weights[] + Btotal to HDFS config

DETERMINISTIC: selectTargetDeterministic(srcPath)
  → Compute hard quotas: Quota[node] = round(W[node]/ΣW × Btotal)
  → CDF sample from eligible nodes (skip quota-exhausted)
  → Skip nodes at counter[node] >= Quota[node]
```

---

## 4 Improvements Validated

| Improvement | Test Case | Result | Validation |
|------------|-----------|--------|------------|
| Real-Time Telemetry | Pre-flight detection | R > 0.30 threshold | ✅ |
| Workload Awareness | TeraSort vs WordCount | R(I/O)=0.16, R(CPU)=0.83 | ✅ +9.2% TeraSort |
| Cross-Layer Eviction | WordCount + KMeans | HDFS + YARN sync | ✅ +19.4%, +17.3% |
| Btotal Ceiling | Sort (small dataset) | Hard quotas prevent clumping | ✅ +13.6% Sort |

---

## Architecture Comparison

| Aspect | ANODE | HR-Pro |
|--------|-------|--------|
| **Detection** | Historical logs | Live kernel polling |
| **Response** | After failure | Pre-flight |
| **Placement** | HDFS only | HDFS + YARN |
| **Workload Classification** | None | CPU-bound vs I/O-bound |
| **Node Eviction** | Weight reduction | Binary (0.0) + YARN vCores=0 |

---

## Conclusion

HR-Pro transforms ANODE from **reactive historical tracker** to **proactive multi-dimensional cluster governance agent**.

- Improvement 1 (Telemetry) → enables pre-flight detection
- Improvement 2 (Workload) → validates with TeraSort +9.2%
- Improvement 3 (Cross-Layer) → closes ANODE gap (WordCount +19.4%)
- Improvement 4 (Btotal) → fixes small-dataset regressions (Sort +13.6%)

**Final claim**: Proactive, multi-dimensional, cross-layer governance outperforms purely reactive historical tracking.

