# Lab archive

Files from the original build on our lab cluster (VMware/VirtualBox VMs, one
master + four workers). They are kept so the history of the project is visible,
but they are **not** the maintained code path and are not run by CI.

| Folder | What is in it |
|---|---|
| [`benchmarks/`](benchmarks/) | Lab benchmark drivers, data generators and log parsers (WordCount, TeraSort, Mahout k-means and Bayes) |
| [`scripts/`](scripts/) | Small helpers used to test capacities and the JobHistory server on the VMs |
| [`notes/`](notes/) | Deployment checklist, capacity-testing notes, the lab VMs' system info and Python packages |

**About numbers in these files.** Some scripts print a "target" or "expected"
improvement. Those are goals taken from the paper before anything was
measured, not results. The lab runs were not logged well enough to publish, so
none of their numbers are claimed anywhere in this repository.

The measured results, with every raw log, come from the reproducible benchmark:
[`scripts/bench/run_bench.py`](../scripts/bench/run_bench.py), results in
[`results/`](../results/), summary in the [main README](../README.md#results).
