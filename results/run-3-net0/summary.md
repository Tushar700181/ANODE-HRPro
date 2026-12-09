| Scenario | Workload | Policy | Runs | Job time (s), mean ± sd | vs default | vs ANODE |
|---|---|---|--:|--:|--:|--:|
| slow-node | terasort | default | 4 | 96.8 ± 9.4 |  |  |
| slow-node | terasort | anode | 4 | 91.9 ± 2.0 | +5.1% |  |
| slow-node | terasort | hrpro | 4 | 97.4 ± 4.8 | -0.6% | -6.0% |
| slow-node | terasort | hrpro2 | 4 | 91.1 ± 9.0 | +5.9% | +0.8% |
| slow-node | wordcount | default | 4 | 132.2 ± 6.4 |  |  |
| slow-node | wordcount | anode | 4 | 128.1 ± 2.5 | +3.1% |  |
| slow-node | wordcount | hrpro | 4 | 128.8 ± 7.2 | +2.6% | -0.5% |
| slow-node | wordcount | hrpro2 | 4 | 129.5 ± 9.4 | +2.1% | -1.1% |
| overload | terasort | default | 4 | 113.9 ± 11.5 |  |  |
| overload | terasort | anode | 4 | 111.6 ± 5.5 | +2.0% |  |
| overload | terasort | hrpro | 4 | 114.5 ± 9.4 | -0.5% | -2.6% |
| overload | terasort | hrpro2 | 4 | 108.5 ± 6.2 | +4.7% | +2.7% |
| overload | wordcount | default | 4 | 145.7 ± 7.4 |  |  |
| overload | wordcount | anode | 4 | 144.8 ± 14.6 | +0.6% |  |
| overload | wordcount | hrpro | 4 | 214.0 ± 7.3 | -46.9% | -47.8% |
| overload | wordcount | hrpro2 | 4 | 192.4 ± 23.4 | -32.0% | -32.8% |

Positive % = faster. Job time = JobHistory finishTime - submitTime. Raw per-run data: runs.csv; every command and its output: raw.log.
