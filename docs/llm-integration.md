# Future LLM Integration Boundary

This repository can provide a scheduling foundation to a separate LLM research repository
without importing LLM runtimes or asserting results for them. The downstream repository owns
its dependencies, workloads, measurement definitions, and conclusions.

## Responsibility Split

| Scheduler foundation | Downstream LLM research repository |
| --- | --- |
| Request enqueueing | vLLM, SGLang, or another inference framework |
| Task lifecycle records | Model loading and model-specific configuration |
| Worker registration and heartbeats | GPU-specific workers and device telemetry |
| Scheduling-policy invocation | Token accounting, TTFT, TPOT, and throughput definitions |
| Timeout, cancellation, and retry mechanics | Inference errors and model-runtime recovery |
| Future generic event records | Dynamic inference traces and load-aware LLM policies |

No LLM engine, GPU dependency, model, token metric, or GPU-specific worker is implemented in
this repository today.

## Intended Data Flow

~~~mermaid
flowchart LR
  Client[Inference client] --> LLMRepo[Downstream LLM research repository]
  LLMRepo --> Scheduler[Scheduler foundation API and queue]
  Scheduler --> Worker[Registered worker lifecycle]
  Worker --> Runtime[Downstream inference runtime]
  Runtime --> Metrics[Downstream TTFT TPOT token and GPU metrics]
  Metrics --> LLMRepo
~~~

The scheduler controls generic queue and lifecycle mechanics. The downstream runtime controls
model execution and reports domain metrics using its own validated data contract. This split
prevents the foundation from taking on unpinned GPU dependencies or making LLM performance
claims it cannot verify.
