# MEC 分布式任务调度平台

[![CI](https://github.com/Ryan-Yii/mec-distributed-task-scheduler/actions/workflows/ci.yml/badge.svg)](https://github.com/Ryan-Yii/mec-distributed-task-scheduler/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/python-%3E%3D3.10-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![License](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![Release](https://img.shields.io/github/v/release/Ryan-Yii/mec-distributed-task-scheduler?label=release)](https://github.com/Ryan-Yii/mec-distributed-task-scheduler/releases/tag/v0.1.0)

[English README](README.md)

这是一个用于 GitHub 展示、本科科研和后续 ML Systems 扩展的研究与教学 MVP，不是生产级
高可用平台。第一阶段使用 Redis 作为唯一状态存储，验证安全任务执行、调度策略、Worker
心跳、重试、超时、取消和可视化监控的完整流程。

## 功能

- FastAPI + Pydantic v2 API，支持 `/docs` 自动文档和统一错误格式。
- Redis 保存任务、队列、Worker 心跳、调度策略和统计数据。
- FIFO、最短作业优先（SJF）、优先级三种稳定排序策略。
- 安全内置任务：`sleep`、确定性素数统计 `compute`、数值统计 `data_processing`。
- 原子领取避免重复执行；真实子进程超时；重试记录；运行中协作式取消。
- Streamlit 四页控制台：Overview、Submit Task、Task Monitor、Workers。
- Docker Compose、pytest、Ruff、烟雾测试和 GitHub Actions。

## 已验证的发布快照

本地通过了 `30 automated tests passed locally.`；此外在 Docker Compose 网络内真实验证了
Redis 原子领取场景，并完成了三个 Worker 的端到端 smoke test。这里不声称覆盖率或下载量。

## 架构

```mermaid
flowchart TD
  User["用户 / Streamlit"] --> API["FastAPI"]
  API --> Redis["Redis"]
  Redis --> Queue["调度器 / 队列"]
  Queue --> W1["Worker 1"]
  Queue --> W2["Worker 2"]
  Queue --> W3["Worker 3"]
  W1 --> Redis
  W2 --> Redis
  W3 --> Redis
```

更多 Redis 键和可靠性边界见[架构文档](docs/architecture.md)。

## 快速启动

默认启动 3 个 Worker 的主命令为：

```bash
docker compose up --build --scale worker=3
```

- FastAPI：<http://localhost:8000>
- API 文档：<http://localhost:8000/docs>
- Streamlit：<http://localhost:8501>

调整 `--scale worker=3` 的数字即可调整 Worker 数量。停止服务但保留 Redis 数据：

```bash
docker compose down
```

需要清理演示数据时可手动使用 `docker compose down -v`；项目不会自动清空数据。

## 本地开发与验证

项目通过 uv 使用独立 Python 3.13 环境，源代码保持 Python 3.10+ 兼容：

```bash
uv sync --all-groups
uv run ruff check .
uv run ruff format --check .
uv run pytest -q
```

有外部 Redis 时可分别启动：

```bash
uv run uvicorn mec_scheduler.api.app:app --reload
uv run python -m mec_scheduler.worker.main
uv run streamlit run src/mec_scheduler/dashboard/app.py
```

## 演示步骤

1. 使用主 Compose 命令启动服务，确认 `/ready`。
2. 确认 `/api/v1/workers` 出现 3 个在线 Worker。
3. 在控制台生成演示批任务，或执行 `uv run python scripts/smoke_test.py`。
4. 在 Task Monitor 查看状态、结果、错误、重试次数和 Worker 分配。
5. 在 Overview 切换策略，并查看 `/api/v1/stats`。

## 调度策略与内置任务

FIFO 按创建时间；SJF 按预计时长；Priority 按较高优先级。相同主排序值时都使用创建时间和
任务 ID 保持稳定顺序。策略切换在下一次领取时立即生效。

`sleep` 接受 0.1-30 秒；`compute` 接受有上限的 `number_limit` 或 `iterations`；
`data_processing` 接受有限数值列表或 `size + seed`，输出 count、mean、min、max、sum。

## 限制与路线图

第一阶段没有认证、跨地域部署、生产级 Redis 高可用、Kubernetes、Prometheus、Grafana、文件
上传、任意代码执行、PyTorch 或模型训练。运行中取消是协作式的，不强制终止任意任务。

第二阶段会通过既有 TaskHandler、TaskRegistry、参数验证和 JSON 结果接口添加基于
scikit-learn 的受控 `ml_training` 任务：选择数据集、模型和超参数，保存指标和模型元数据，
并在 Streamlit 展示训练过程和评估。详见[路线图](docs/roadmap.md)。

## 截图

以下截图均来自实际运行中的 Compose 平台：

![Overview](docs/images/overview.png)

![Task Monitor](docs/images/task-monitor.png)

![Workers](docs/images/workers.png)

![FastAPI 文档](docs/images/api-docs.png)

<details>
<summary>Submit Task</summary>

![Submit Task](docs/images/submit-task.png)
</details>
