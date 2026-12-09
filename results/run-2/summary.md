| Scenario | Workload | Policy | Runs | Job time (s), mean ± sd | vs default | vs ANODE |
|---|---|---|--:|--:|--:|--:|
| slow-node | terasort | default | 4 | 45.2 ± 1.3 |  |  |
| slow-node | terasort | anode | 4 | 46.4 ± 1.3 | -2.5% |  |
| slow-node | terasort | hrpro | 4 | 45.8 ± 0.4 | -1.3% | +1.2% |
| slow-node | terasort | hrpro2 | 4 | 43.5 ± 1.9 | +3.7% | +6.1% |
| slow-node | wordcount | default | 4 | 63.0 ± 8.5 |  |  |
| slow-node | wordcount | anode | 4 | 60.6 ± 3.0 | +3.8% |  |
| slow-node | wordcount | hrpro | 4 | 67.3 ± 12.3 | -6.8% | -11.0% |
| slow-node | wordcount | hrpro2 | 4 | 71.5 ± 1.5 | -13.5% | -17.9% |
| overload | terasort | default | 4 | 53.3 ± 4.1 |  |  |
| overload | terasort | anode | 4 | 51.2 ± 4.0 | +3.9% |  |
| overload | terasort | hrpro | 4 | 53.0 ± 1.6 | +0.7% | -3.4% |
| overload | terasort | hrpro2 | 4 | 54.1 ± 7.7 | -1.5% | -5.6% |
| overload | wordcount | default | 4 | 70.5 ± 4.8 |  |  |
| overload | wordcount | anode | 4 | 69.7 ± 5.3 | +1.2% |  |
| overload | wordcount | hrpro | 4 | 101.8 ± 4.1 | -44.3% | -46.1% |
| overload | wordcount | hrpro2 | 4 | 93.2 ± 15.3 | -32.2% | -33.8% |

Positive % = faster. Job time = JobHistory finishTime - submitTime. Raw per-run data: runs.csv; every command and its output: raw.log.
