---
layout: page
title: Performance
description: Separate embedded-engine measurements from broker comparisons, and read every number with its workload context.
permalink: /performance/
---
## Performance at a glance
These are historical measurements published for September 2026. They are reproducible baselines, not hardware-independent guarantees or release SLAs.

### Hyrx Core — embedded path
| Workload | Throughput | p50 latency |
|---|---:|---:|
| 64 B publish → route → consume → ack | 716,765 msg/s | 1.00 µs |
| 256 B | 276,073 msg/s | 2.38 µs |
| 1 KiB | 85,005 msg/s | 7.29 µs |
| 64 KiB | 1,376 msg/s | 465.25 µs |

### Hyrx Core — 256 B transport matrix
| Execution path | Throughput | p50 latency |
|---|---:|---:|
| Direct / embedded | 280,144 msg/s | 3.36 µs |
| Unix-domain socket | 117,943 msg/s | 8.21 µs |
| Hyrx TCP | 67,460 msg/s | 14.28 µs |
| AMQP over TCP | 40,094 msg/s | 23.27 µs |

### HyrxMQ — three-broker comparison
The 15 September 2026 comparison evaluated HyrxMQ, RabbitMQ 4.x and LavinMQ across 80 workload cells.

| Metric | HyrxMQ |
|---|---:|
| Workload cells measured | 80 |
| Cells won | 50 / 80 (62.5%) |
| Publish, 64 B, 32 connections | 676,490 msg/s |
| Publish, 1 KiB, 32 connections | 592,326 msg/s |
| Publish/get, 16 KiB, 16 connections | 24,710 msg/s |
| Publisher confirms, 1 KiB, 32 connections | 25,637 msg/s |

HyrxMQ led publish, publish/get and publisher-confirm workload groups in the reported geometric-mean comparison. LavinMQ led the fan-out group. This is not a blanket claim that HyrxMQ is faster for every workload.

## Methodology and limits
The broker comparison ran all three brokers in containers on one host, with equal 4-CPU / 2-GiB limits, one compiled Go client and seven rotated repetitions per cell. Results use medians. The report records host signature, image digests, all 80 cells and fairness qualifications.

These results do not establish cross-machine performance, open-loop producer capacity, durable-message throughput, cluster performance or a universal broker ranking. Core transport tests, broker comparisons and thresholded certification are separate programmes.

## Primary evidence
- [Three-broker report](https://github.com/zharia/HyrxMQ/blob/main/benchmarks/perf/three_broker/REPORT_FINAL2.md)
- [Core benchmark report](https://github.com/zharia/HyrxMQ/blob/main/program-increments/v0.0.1-alpha/milestones/0003_phase-1-7-audit/reports/benchmarks.md)
- [Benchmarking guide](https://github.com/zharia/HyrxMQ/blob/main/docs/BENCHMARKING.md)
- [Performance specification](https://github.com/zharia/HyrxMQ/blob/main/docs/PERFORMANCE.md)
- [Certification programme](https://github.com/zharia/HyrxMQ/blob/main/benchmarks/certification/README.md)
