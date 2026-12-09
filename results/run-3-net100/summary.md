| Scenario | Workload | Policy | Runs | Job time (s), mean ± sd | vs default | vs ANODE |
|---|---|---|--:|--:|--:|--:|
| slow-node | terasort | default | 4 | 86.7 ± 6.5 |  |  |
| slow-node | terasort | anode | 4 | 94.7 ± 5.1 | -9.3% |  |
| slow-node | terasort | hrpro | 4 | 99.8 ± 8.4 | -15.2% | -5.4% |
| slow-node | terasort | hrpro2 | 4 | 110.3 ± 13.3 | -27.3% | -16.5% |
| slow-node | wordcount | default | 4 | 107.9 ± 3.6 |  |  |
| slow-node | wordcount | anode | 4 | 105.5 ± 2.3 | +2.3% |  |
| slow-node | wordcount | hrpro | 4 | 107.1 ± 4.1 | +0.7% | -1.6% |
| slow-node | wordcount | hrpro2 | 4 | 106.3 ± 7.2 | +1.5% | -0.8% |
| overload | terasort | default | 4 | 90.6 ± 6.7 |  |  |
| overload | terasort | anode | 4 | 103.0 ± 6.9 | -13.7% |  |
| overload | terasort | hrpro | 4 | 97.9 ± 3.4 | -8.1% | +5.0% |
| overload | terasort | hrpro2 | 4 | 102.0 ± 2.9 | -12.6% | +1.0% |
| overload | wordcount | default | 4 | 122.5 ± 5.2 |  |  |
| overload | wordcount | anode | 4 | 125.0 ± 6.7 | -2.0% |  |
| overload | wordcount | hrpro | 4 | 174.4 ± 2.3 | -42.4% | -39.6% |
| overload | wordcount | hrpro2 | 4 | 158.1 ± 23.1 | -29.1% | -26.5% |

Positive % = faster. Job time = JobHistory finishTime - submitTime. Raw per-run data: runs.csv; every command and its output: raw.log.
