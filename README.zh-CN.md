# MEC 分布式任务调度器

[![CI](https://github.com/Ryan-Yii/mec-distributed-task-scheduler/actions/workflows/ci.yml/badge.svg)](https://github.com/Ryan-Yii/mec-distributed-task-scheduler/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/python-%3E%3D3.10-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![License](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![Release](https://img.shields.io/github/v/release/Ryan-Yii/mec-distributed-task-scheduler?label=release)](https://github.com/Ryan-Yii/mec-distributed-task-scheduler/releases/tag/v0.1.0)

[English README](README.md)

这是一个面向研究的参考实现，用于研究可靠的分布式任务执行与策略控制调度。Phase 1 强调透明的系统机制和可复现行为，而非生产部署。

## 系统概览

| 领域 | 当前实现 |
| --- | --- |
| 控制面 | FastAPI |
| 状态与队列 | Redis |
| 执行 | 可扩展 Worker |
| 策略 | FIFO、SJF、Priority |
| 可靠性 | 原子领取、重试、超时、心跳 |
| 可观测性 | Streamlit dashboard |
| 部署 | Docker Compose |
| 验证 | pytest、真实 Redis 测试、smoke test、CI |

当前 Phase 1 是通用分布式任务调度基础设施，尚未建模无线链路、移动设备、edge/cloud placement、传输能耗或 MEC 卸载决策；也不执行任意模型训练。它为后续受控 ML workload 与调度研究提供系统基础。

## 可靠性边界

- Redis WATCH/MULTI 原子领取可避免并发 Worker 成功领取同一条 queued record。
- 中央状态机只允许 PENDING -> QUEUED -> RUNNING -> SUCCESS、FAILED 或 CANCELLED；重试从 RUNNING 回到 QUEUED。
- FIFO、SJF、Priority 都有稳定的创建时间和任务 ID tie-break。
- Worker 心跳用于推导 online/offline 状态。
- 已注册任务在子进程内运行并具有真实 timeout；运行中取消仅是协作式的。
- Phase 1 中 Redis 是任务、队列、策略和 Worker 状态的唯一来源。

项目不提供端到端 exactly-once execution。Worker 在领取后崩溃可能留下 RUNNING 记录，当前没有自动 lease recovery；外部副作用需要调用方自行设计幂等性。Redis 数据丢失会丢失 Phase 1 状态。这些是研究系统的明确边界，不是生产级保证。

## 快速启动

~~~bash
docker compose up --build --scale worker=3
~~~

- FastAPI 服务：`http://localhost:8000`
- OpenAPI 文档：`http://localhost:8000/docs`
- Streamlit dashboard：`http://localhost:8501`

这些是默认 Docker Compose 端口。停止但保留数据：

~~~bash
docker compose down
~~~

项目绝不会自动删除 volume；只有明确要清空演示数据时才手动运行 docker compose down -v。

本地验证：

~~~bash
uv sync --all-groups
uv run ruff check .
uv run ruff format --check .
uv run pytest -q
~~~

## 计划中的 Phase 1.1 Benchmark

当前 Phase 1 提供调度与执行系统基础。后续 Phase 1.1 将统一完成研究级策略
benchmark，包括：

- 确定性和可重复 workload；
- 多随机种子重复运行；
- FIFO、SJF、Priority 对比；
- 多种任务分布和 Worker 数量；
- queue wait、turnaround、throughput、fairness、retry 和 timeout；
- 故障注入与恢复实验；
- 原始记录重建验证和明确的解释边界。

当前 `main` 不报告任何策略性能实验结果。

## 当前范围与非目标

已实现：typed task submission、Redis records/queue、FIFO/SJF/Priority、atomic claim、多 Worker、heartbeat、timeout isolation、retries、cooperative cancellation、Streamlit、Docker Compose、自动化测试。

未实现：network-aware MEC placement、设备或 edge/cloud topology、带宽/传输时延/能耗/QoE 卸载指标、认证、multi-tenancy、Kubernetes、HA Redis、生产安全、reinforcement learning、任意代码执行或任意模型训练。

## 路线图

- **Phase 1.1：研究级系统 benchmark** - 可重复 workload、策略 latency/throughput 记录、failure injection。
- **Phase 2：MEC-aware scheduling** - edge node metadata、capacity/load、deadline-aware placement、network/execution latency、energy/QoE metrics 和动态 workload。
- **Phase 3：learning-based scheduling** - 受控 ML workload、contextual/RL policy、generalization tests、safety fallback，以及与规则和优化方法的比较。

## 相关项目

面向论文的 QoE 与公平感知 MEC 优化实验见 [mec-rdho-offloading](https://github.com/Ryan-Yii/mec-rdho-offloading)。

## License

[MIT License](LICENSE)。
