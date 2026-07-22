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

- FastAPI 服务：<http://localhost:8000>
- OpenAPI 文档：<http://localhost:8000/docs>
- Streamlit dashboard：<http://localhost:8501>

这些是 `docker-compose.yml` 中的默认端口；本地进程可通过 `API_BASE_URL` 和 `REDIS_URL` 配置。停止但保留数据：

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

## 可复现策略基准

benchmark 使用相同的固定随机种子、受限 sleep workload，分别执行 FIFO、SJF 和 Priority。每个策略使用临时、隔离的 Redis namespace，并向指定目录导出 workload、配置、原始任务记录、汇总和环境元数据。

~~~bash
uv run python scripts/benchmark_policies.py \
  --task-count 24 --worker-count 3 --seed 20260722 \
  --output-dir benchmark-results/local
~~~

输出包括 throughput、mean/P50/P95 queue wait、mean/P95 turnaround、完成状态、retry/timeout 和每个 Worker 的任务数，仅报告可由真实生命周期时间戳推导的指标。设计与边界见 [benchmarking.md](docs/benchmarking.md)。

仓库在 [docs/examples/benchmark](docs/examples/benchmark) 提交了一组小型、真实的本地示例结果，并提供从原始任务记录重建摘要的验证命令：

~~~bash
uv run python scripts/validate_benchmark_output.py docs/examples/benchmark
~~~

这些测量描述一个本地环境，仅用于展示 benchmarking workflow。它们不是可迁移的系统性能结论，也不能证明任何策略具有普遍优势。

## 当前范围与非目标

已实现：typed task submission、Redis records/queue、FIFO/SJF/Priority、atomic claim、多 Worker、heartbeat、timeout isolation、retries、cooperative cancellation、Streamlit、Docker Compose、自动化测试。

未实现：network-aware MEC placement、设备或 edge/cloud topology、带宽/传输时延/能耗/QoE 卸载指标、认证、multi-tenancy、Kubernetes、HA Redis、生产安全、reinforcement learning、任意代码执行或任意模型训练。

## 路线图

- **Phase 1.1：可复现策略 benchmark** - 已完成确定性 workload、隔离 namespace、原始记录导出、摘要重建和本地示例文档；failure injection 仍是后续工作。
- **Phase 2：MEC-aware scheduling** - edge node metadata、capacity/load、deadline-aware placement、network/execution latency、energy/QoE metrics 和动态 workload。
- **Phase 3：learning-based scheduling** - 受控 ML workload、contextual/RL policy、generalization tests、safety fallback，以及与规则和优化方法的比较。

## 相关项目

面向论文的 QoE 与公平感知 MEC 优化实验见 [mec-rdho-offloading](https://github.com/Ryan-Yii/mec-rdho-offloading)。

## License

[MIT License](LICENSE)。
