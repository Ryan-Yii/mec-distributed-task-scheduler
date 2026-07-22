# Roadmap

## Current Phase 1

The current system covers typed task submission, Redis records and queueing, FIFO/SJF/Priority scheduling, atomic claiming, registered safe tasks, multi-worker execution, heartbeats, retries, timeout isolation, cooperative cancellation, API/dashboard visibility, Docker Compose, and tests.

It is a research-oriented distributed-systems implementation, not a production HA or multi-region platform. It does not yet model MEC network topology, placement, bandwidth, transmission energy, QoE, or arbitrary ML training workloads.

## Phase 1.1: Reproducible Policy Benchmarking

- Completed: repeatable workload generation and isolated FIFO/SJF/Priority benchmarking.
- Completed: exported raw records, reconstructable queue-wait/turnaround/throughput summaries, and local-environment interpretation limits.
- Next: failure-injection experiments and recovery behavior after the current lifecycle foundation is stable.

## Phase 2: MEC-Aware Scheduling

- Edge-node registry, capacity, and load metadata.
- Task deadlines and placement policies.
- Network and execution-latency models.
- Energy and QoE metrics.
- Dynamic workloads and explicit comparison conditions.

## Phase 3: Learning-Based Scheduling

- Controlled ML workload handlers.
- Contextual or reinforcement-learning policy experiments.
- Generalization and robustness tests.
- Safety fallbacks.
- Comparisons with rule-based and optimization policies.

Phase 2 and Phase 3 are directions, not current functionality.
