# Maintenance Roadmap

The v0.3.0 research foundation freezes the Scheduler's general feature set. This repository does
not plan additional MEC simulations, reinforcement-learning scheduling, Kubernetes orchestration,
multi-tenancy, or generic scheduling algorithms.

## Maintenance

- Fix verified defects in the task lifecycle, Redis persistence, leases, fencing, recovery,
  idempotent submission, and experiment-data contracts.
- Preserve API, Redis-schema, and exported-data compatibility where practical; document any
  necessary minimal migration.
- Maintain tested Docker Compose, documentation, examples, and supported Python compatibility.

## Downstream Integration

- Accept only the smallest generic interface changes needed for a downstream research system to
  integrate safely with the queue, workers, lifecycle, policies, events, traces, and manifests.
- Keep LLM inference runtimes, GPU-specific workers, dynamic inference workloads, token metrics,
  TTFT, TPOT, throughput studies, load-aware policies, and all experiment conclusions in separate
  repositories.

This roadmap is a maintenance boundary, not a release schedule or a performance claim.
