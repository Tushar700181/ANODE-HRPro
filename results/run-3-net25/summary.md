| Scenario | Workload | Policy | Runs | Job time (s), mean ± sd | vs default | vs ANODE |
|---|---|---|--:|--:|--:|--:|
| slow-node | terasort | default | 4 | 94.9 ± 10.4 |  |  |
| slow-node | terasort | anode | 4 | 164.1 ± 11.3 | -73.0% |  |
| slow-node | terasort | hrpro | 4 | 168.2 ± 51.2 | -77.3% | -2.5% |
| slow-node | terasort | hrpro2 | 4 | 160.2 ± 24.5 | -68.9% | +2.4% |
| slow-node | wordcount | default | 4 | 111.8 ± 6.8 |  |  |
| slow-node | wordcount | anode | 4 | 100.5 ± 3.2 | +10.2% |  |
| slow-node | wordcount | hrpro | 4 | 102.3 ± 2.6 | +8.5% | -1.9% |
| slow-node | wordcount | hrpro2 | 4 | 121.6 ± 16.2 | -8.7% | -21.1% |
| overload | terasort | default | 4 | 102.8 ± 9.1 |  |  |
| overload | terasort | anode | 4 | 161.1 ± 13.2 | -56.6% |  |
| overload | terasort | hrpro | 4 | 152.6 ± 10.0 | -48.4% | +5.2% |
| overload | terasort | hrpro2 | 4 | 161.6 ± 19.3 | -57.1% | -0.3% |
| overload | wordcount | default | 4 | 129.5 ± 9.3 |  |  |
| overload | wordcount | anode | 4 | 121.8 ± 4.9 | +5.9% |  |
| overload | wordcount | hrpro | 4 | 164.8 ± 1.6 | -27.3% | -35.3% |
| overload | wordcount | hrpro2 | 4 | 165.1 ± 17.6 | -27.5% | -35.5% |

Positive % = faster. Job time = JobHistory finishTime - submitTime. Raw per-run data: runs.csv; every command and its output: raw.log.
