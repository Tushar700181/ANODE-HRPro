# ANODE & HR-Pro Papers: Quick Reference

## ANODE (6 Equations)

**Eq.1**: NDTi(t) = Texec(t) / W(t) — Slowness (s/byte)
**Eq.2**: avg_NDTi = (1/|Ti|) × Σ NDTi(t) — Average slowness
**Eq.3**: Ci = 1 / avg_NDTi — Capacity (bytes/s)
**Eq.4**: BAi = (Ci / ΣCj) × Btotal — Block quota (deterministic)
**Eq.5**: Pi = Ci / ΣCj — CDF sampling probability
**Eq.6**: LV = variance(BAi/Ci) — Load variance

## Expected Results

| Test | Setup | Vanilla | ANODE/HR-Pro | Expected Gain |
|------|-------|---------|--------------|---------------|
| 1 | 50% CPU cap on Worker 1 | 110-120s | 95-100s | 15-25% |
| 2 | Above + dynamic stress on Worker 3 | 150+s | 90-100s | 35-45% |

## Key Insight

ANODE places **fewer blocks on slow nodes**, **more on fast nodes** → balanced completion times.

HR-Pro adds **live monitoring** to detect dynamic failures and avoid them in real-time.

## Core Algorithm (3 Stages)

1. **Profile**: Measure NDT → compute capacities → output weights
2. **Configure**: Update HDFS, wait 20s for reload
3. **Place**: Respect quotas using CDF sampling

See docs/ for full details.
