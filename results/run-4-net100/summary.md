| Scenario | Workload | Policy | Runs | Job time (s), mean ± sd | vs default | vs ANODE |
|---|---|---|--:|--:|--:|--:|
| slow-node | terasort | default | 4 | 88.0 ± 8.4 |  |  |
| slow-node | terasort | anode | 4 | 105.1 ± 13.4 | -19.5% |  |
| slow-node | terasort | anode-local | 4 | 89.8 ± 4.0 | -2.1% |  |
| slow-node | terasort | hrpro-local | 4 | 88.2 ± 4.6 | -0.3% | +1.8% vs anode-local |
| slow-node | wordcount | default | 4 | 109.8 ± 1.7 |  |  |
| slow-node | wordcount | anode | 4 | 110.4 ± 2.8 | -0.5% |  |
| slow-node | wordcount | anode-local | 4 | 110.5 ± 3.4 | -0.6% |  |
| slow-node | wordcount | hrpro-local | 4 | 109.2 ± 3.3 | +0.6% | +1.2% vs anode-local |
| overload | terasort | default | 4 | 91.3 ± 2.7 |  |  |
| overload | terasort | anode | 4 | 102.7 ± 3.6 | -12.5% |  |
| overload | terasort | anode-local | 4 | 89.5 ± 3.6 | +2.0% |  |
| overload | terasort | hrpro-local | 4 | 96.9 ± 7.2 | -6.2% | -8.3% vs anode-local |
| overload | wordcount | default | 4 | 130.1 ± 15.6 |  |  |
| overload | wordcount | anode | 4 | 126.0 ± 7.5 | +3.2% |  |
| overload | wordcount | anode-local | 4 | 153.0 ± 27.7 | -17.6% |  |
| overload | wordcount | hrpro-local | 4 | 126.7 ± 7.6 | +2.6% | +17.2% vs anode-local |

Positive % = faster. Job time = JobHistory finishTime - submitTime. Raw per-run data: runs.csv; every command and its output: raw.log.
