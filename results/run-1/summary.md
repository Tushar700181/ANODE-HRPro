| Scenario | Workload | Policy | Runs | Job time (s), mean ± sd | vs default | vs ANODE |
|---|---|---|--:|--:|--:|--:|
| slow-node | terasort | default | 5 | 54.5 ± 1.0 |  |  |
| slow-node | terasort | anode | 5 | 55.7 ± 0.8 | -2.2% |  |
| slow-node | terasort | hrpro | 5 | 56.5 ± 2.2 | -3.6% | -1.4% |
| slow-node | wordcount | default | 5 | 77.1 ± 10.1 |  |  |
| slow-node | wordcount | anode | 5 | 77.9 ± 5.2 | -1.0% |  |
| slow-node | wordcount | hrpro | 5 | 81.3 ± 7.3 | -5.5% | -4.4% |
| overload | terasort | default | 5 | 63.0 ± 3.7 |  |  |
| overload | terasort | anode | 5 | 63.1 ± 5.7 | -0.2% |  |
| overload | terasort | hrpro | 5 | 62.3 ± 3.0 | +1.1% | +1.3% |
| overload | wordcount | default | 5 | 93.4 ± 8.6 |  |  |
| overload | wordcount | anode | 5 | 88.6 ± 10.5 | +5.2% |  |
| overload | wordcount | hrpro | 5 | 125.3 ± 0.9 | -34.1% | -41.5% |

Positive % = faster. Job time = JobHistory finishTime - submitTime. Raw per-run data: runs.csv; every command and its output: raw.log.
