| Scenario | Workload | Policy | Runs | Job time (s), mean ± sd | vs default | vs ANODE |
|---|---|---|--:|--:|--:|--:|
| slow-node | terasort | default | 4 | 108.8 ± 11.9 |  |  |
| slow-node | terasort | anode | 4 | 166.3 ± 22.9 | -52.9% |  |
| slow-node | terasort | anode-local | 4 | 112.5 ± 3.2 | -3.4% |  |
| slow-node | terasort | hrpro-local | 4 | 112.9 ± 13.7 | -3.8% | -0.4% vs anode-local |
| slow-node | wordcount | default | 4 | 114.3 ± 4.6 |  |  |
| slow-node | wordcount | anode | 4 | 108.6 ± 5.7 | +5.0% |  |
| slow-node | wordcount | anode-local | 4 | 108.1 ± 4.5 | +5.4% |  |
| slow-node | wordcount | hrpro-local | 4 | 107.2 ± 6.2 | +6.2% | +0.8% vs anode-local |
| overload | terasort | default | 4 | 110.5 ± 9.6 |  |  |
| overload | terasort | anode | 4 | 197.4 ± 26.8 | -78.7% |  |
| overload | terasort | anode-local | 4 | 109.3 ± 6.9 | +1.0% |  |
| overload | terasort | hrpro-local | 4 | 111.6 ± 3.8 | -1.0% | -2.0% vs anode-local |
| overload | wordcount | default | 4 | 128.0 ± 5.9 |  |  |
| overload | wordcount | anode | 4 | 123.9 ± 10.1 | +3.2% |  |
| overload | wordcount | anode-local | 4 | 124.2 ± 11.4 | +3.0% |  |
| overload | wordcount | hrpro-local | 4 | 132.2 ± 13.1 | -3.3% | -6.5% vs anode-local |

Positive % = faster. Job time = JobHistory finishTime - submitTime. Raw per-run data: runs.csv; every command and its output: raw.log.
