# MEC 分布式任务调度器

[![CI](https://github.com/Ryan-Yii/mec-distributed-task-scheduler/actions/workflows/ci.yml/badge.svg)](https://github.com/Ryan-Yii/mec-distributed-task-scheduler/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/python-%3E%3D3.10-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![License](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

[English README](README.md)

MEC 分布式任务调度器是可供下游研究系统复用的 Redis-backed 分布式任务调度基础设施，
未来的 LLM 推理 Benchmark 和负载感知调度项目可以在此基础上构建。它提供透明的任务执行和
策略控制机制；它不是独立扩张的 MEC 调度论文路线，也不是生产服务。

## 当前状态

项目当前处于 **foundation** 阶段。

| 领域 | 当前实现 |
| --- | --- |
| 控制面 | FastAPI |
| 状态与队列 | Redis |
| 执行 | 使用已注册安全任务的可扩展 Worker |
| 策略 | FIFO、Shortest Job First (SJF)、Priority |
| 可靠性机制 | 原子领取、执行 lease、带 fencing 的恢复、重试、超时、心跳、协作式取消、可选幂等提交 |
| 可视化 | Streamlit dashboard |
| 部署 | Docker Compose |
| 验证 | pytest、真实 Redis 测试、smoke test、CI |

已实现：类型化任务提交、Redis 任务和队列记录、三种基础策略、原子领取、多 Worker、
心跳、超时隔离、重试、协作式取消、结构化 Handler/策略契约、有限 Worker capability、
结构化生命周期事件与 JSONL 导出、确定性 workload replay、run manifest、数据验证、
可续租的执行 lease、带 fencing 的过期任务恢复、可选幂等提交、dashboard 可视化、
Docker Compose 和自动化测试。

未实现：正式策略性能结论、端到端 exactly-once execution、HA Redis、认证、multi-tenancy、
Kubernetes、生产安全、GPU Worker、LLM 推理引擎、模型执行、Token 指标、TTFT、TPOT 或负载感知
LLM 策略。`main` 不报告某种策略更快、更公平或整体更优的结论。

后续 Benchmark 必须由可复现 workload、重复实验、原始数据和明确的解释边界支持。现有的
诊断性 benchmark 工具不是已完成的研究评测，也不构成通用性能结论。

## 可靠性边界

- Redis WATCH/MULTI 原子地防止两个并发 Worker 成功领取同一条 queued record，并绑定新的
  execution token 和有界执行 lease。
- 中央状态机只允许 `PENDING -> QUEUED -> RUNNING -> SUCCESS`、`FAILED` 或 `CANCELLED`，
  并允许从 `RUNNING` 重试到 `QUEUED`。
- FIFO、SJF、Priority 使用已记录的稳定创建时间和任务 ID tie-break。
- Worker 会注册并刷新心跳；online/offline 状态由心跳年龄推导。
- 已注册任务在子进程中运行，并具有真实 timeout；运行期间 Worker 会续租。运行中的取消仍是
  协作式的，依赖 Handler 检查取消信号。
- 独立 recovery 服务会在 lease 到期且仍可重试时重新入队，否则以 `lease_expired` 标记为
  `FAILED`；若恢复时已经请求取消，则取消优先。
- 可选的 idempotency key 在有界保留期内去重相同的规范化请求；同一 key 对应不同请求会被拒绝。
- Redis 是任务、队列、lease、幂等索引、策略和 Worker 状态的唯一来源。

当前不是端到端 exactly-once execution。执行 lease 到期后 Handler 可能再次执行，因此外部
副作用仍需要 Handler 自行设计幂等性。fencing 可阻止陈旧 Worker 覆盖 Scheduler 状态，但不能
撤销它已经产生的外部副作用。Redis 持久化丢失会造成调度状态、lease 和幂等索引丢失。没有 lease
的旧 `RUNNING` record 不会被猜测为已过期，需由运维人员明确处理。这些是研究基础设施的明确
限制，不是生产级保证。

## 快速启动

Docker Compose 使用可扩展的 Worker 服务：

~~~bash
docker compose up --build --scale worker=3
~~~

- FastAPI 服务：`http://localhost:8000`
- OpenAPI 文档：`http://localhost:8000/docs`
- Streamlit dashboard：`http://localhost:8501`

这些是默认 Docker Compose 端口。停止但保留 Redis 数据：

~~~bash
docker compose down
~~~

项目不会自动删除 volume。只有明确要清空命名的演示数据时才使用
`docker compose down -v`。

Compose 还会启动一个 `recovery` 服务。它对已过期的执行 lease 进行有界扫描；每个 Worker
不会各自扫描所有任务 record。修改 lease 时长，或运行带外部副作用的自定义 Handler 前，请先阅读
[配置说明](docs/configuration.md)和[故障恢复说明](docs/failure-recovery.md)。

本地开发：

~~~bash
uv sync --all-groups
uv run ruff check .
uv run ruff format --check .
uv run pytest -q
~~~

## 架构

~~~mermaid
flowchart TD
  User --> API
  API --> Repository
  Repository --> Redis
  WorkerRunner --> Repository
  WorkerRunner --> ChildProcess
  ChildProcess --> WorkerRunner
  API --> Streamlit
~~~

关于 key、合法状态转换、原子领取和失败模式，见[架构文档](docs/architecture.md)。

## 与下游研究的关系

`mec-distributed-task-scheduler` 提供可复用的队列、Worker 注册和心跳、任务生命周期
处理与基础策略控制接口。下游研究仓库可以在这些机制上构建可控 workload 和领域实验，但
不能将本仓库视为其结论的证据。

- [mec-rdho-offloading](https://github.com/Ryan-Yii/mec-rdho-offloading) 是独立的、面向论文
  的 MEC 优化实验项目。
- 未来的 LLM 研究仓库可以复用本基础设施的请求队列、Worker、生命周期记录和策略调用；
  它必须自行负责模型推理、GPU Worker、动态请求负载、TTFT、TPOT、吞吐量和负载感知策略。
  此处不添加任何尚未公开仓库的链接。

参阅 [LLM 集成指南](docs/llm-integration.md) 和已经实现的
[扩展点边界](docs/extension-points.md)。[实验数据 schema](docs/experiment-schema.md)
记录 trace、manifest、事件、导出和验证契约。

## 路线图

- **v0.1.x：**稳定的分布式调度基础，包括 API、Redis、Worker、任务生命周期、基础策略、
  测试和 Docker Compose。
- **v0.2.x：**维护和扩展已经实现的 Handler、策略、capability、事件、trace、manifest
  与验证接口，不加入领域专用运行时。
- **v0.3.x：**维护执行 lease、fencing、恢复和幂等提交；只增加保持兼容性的故障恢复增强。
- **下游研究：**在独立研究仓库中进行 LLM inference benchmarking 和 load-aware scheduling。

不承诺具体发布日期。详细内容见[路线图](docs/roadmap.md)。

## License

[MIT License](LICENSE)。
