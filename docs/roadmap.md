# Roadmap

## Phase 1

The current MVP covers Redis state, FIFO/SJF/Priority scheduling, registered safe tasks,
worker heartbeats, retries, cooperative cancellation, API/dashboard visibility, Compose, and
tests. It is for research and teaching, not a production HA or multi-region system.

## Phase 2: controlled ML training

Phase 2 will register an `ml_training` handler using scikit-learn. It will support selecting
a controlled dataset, model, and hyperparameters; save training metrics and model metadata;
and visualize progress and evaluation in Streamlit. Only after that will dynamic or learning
scheduling be evaluated. This phase does not implement scikit-learn, PyTorch, or ML training.
