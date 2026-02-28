# Celery Demo (FastAPI + Web UI)

这是一个用于学习和演示 Celery 的示例项目，包含：

- Celery 任务定义（`celery_app.py`）
- FastAPI 接口与简单 Web UI（`api.py` + `templates/` + `static/`）
- 基于 Redis 的消息队列与结果后端

## Celery 是什么

Celery 是 Python 生态中常用的异步任务队列系统。它的核心价值是把耗时任务从主请求流程中拆出去，让后台 worker 异步处理。

典型场景：

- 发送邮件、短信、消息通知
- 图片/文件处理
- 报表生成
- 定时任务（结合 Celery Beat）
- 批量并发任务与任务编排（group/chain/chord）

## 这个项目的意图

这个仓库的目标不是“开箱即用生产系统”，而是“帮助你快速跑通 Celery 的关键链路”：

1. 定义任务
2. 启动 worker
3. 通过 API/UI 提交任务
4. 查询任务状态与结果

你可以把它当成一个最小可运行样例（MVP demo），用于理解机制、做 PoC、或作为后续业务项目的起点。

## 当前实现能力与边界（重要）

当前版本已经支持：

- 使用 Redis 持久化任务元数据与工作流元数据（独立于 Celery backend）
- UI 中发起单任务、发起工作流、重试/撤销任务、重跑/撤销工作流
- 工作流编排示例：`chain`、`group`、`chord`

仍需注意：

- 这是示例项目，仍未内置登录鉴权、限流、审计追责体系
- 任务输入输出大对象不建议直接写入 Redis（建议外部对象存储）
- 生产环境依然建议 Linux/容器运行 worker

如果你要上线，请至少补齐：

- 任务元数据持久化（数据库）
- API 鉴权与权限控制
- 限流、重试策略、告警监控
- 独立部署 worker（建议 Linux/容器环境）

## 快速开始

### 1) 创建虚拟环境并安装依赖

```bash
python -m venv myenv

# Linux/Mac
source myenv/bin/activate

# Windows PowerShell
# .\myenv\Scripts\Activate.ps1

pip install -r requirements.txt
```

### 2) 启动 Redis

```bash
redis-server
```

### 3) 启动 Celery worker

```bash
celery -A celery_app worker --loglevel=info
```

### 4) 启动 FastAPI

```bash
uvicorn api:app --reload --host 0.0.0.0 --port 8000
```

访问 `http://127.0.0.1:8000/` 打开 Web UI。

## 可用任务与编排（示例）

项目内置了多种任务，覆盖 Celery 常见能力：

- 异步任务：`send_email`、`process_image`、`generate_report`
- 基础编排任务：`download_data`、`parse_data`、`save_to_db`
- 批量任务：`process_user_data`
- chord 汇总回调：`aggregate_user_results`
- 定时任务：`backup_database`、`sync_external_data`、`system_health_check`

内置工作流模板：

- `pipeline_chain`：下载 -> 解析 -> 入库
- `batch_group`：并行处理用户数据
- `batch_chord`：并行处理用户数据后汇总

## API 示例

提交任务：

```bash
curl -X POST "http://127.0.0.1:8000/api/tasks" \
  -H "Content-Type: application/json" \
  -d '{"task":"send_email","args":["a@b.com","Hello","Body"],"kwargs":{}}'
```

查询任务列表：

```bash
curl "http://127.0.0.1:8000/api/tasks"
```

查询单个任务：

```bash
curl "http://127.0.0.1:8000/api/tasks/<task_id>"
```

提交工作流：

```bash
curl -X POST "http://127.0.0.1:8000/api/workflows" \
  -H "Content-Type: application/json" \
  -d '{"workflow":"pipeline_chain","params":{"url":"http://api.example.com/data"}}'
```

查询工作流列表：

```bash
curl "http://127.0.0.1:8000/api/workflows"
```

任务管理操作：

```bash
# 撤销任务
curl -X POST "http://127.0.0.1:8000/api/tasks/<task_id>/revoke" -H "Content-Type: application/json" -d '{"terminate":false}'

# 重试任务
curl -X POST "http://127.0.0.1:8000/api/tasks/<task_id>/retry"
```

工作流管理操作：

```bash
# 撤销工作流
curl -X POST "http://127.0.0.1:8000/api/workflows/<workflow_id>/revoke"

# 重跑工作流
curl -X POST "http://127.0.0.1:8000/api/workflows/<workflow_id>/retry"
```

## 测试与验证

本项目当前使用 `unittest`，不依赖 `pytest`。

在虚拟环境中运行：

```bash
# Windows PowerShell
.\myenv\Scripts\Activate.ps1

# 运行全量单元测试（任务编排 + API）
python -m unittest -v

# 语法检查（编译）
python -m compileall api.py celery_app.py test.py test_api.py
```

测试说明：

- `test.py` 覆盖 Celery 任务与 `chain/group/chord` 编排
- `test_api.py` 覆盖 FastAPI 管理接口（使用 FakeRedis，不依赖真实 Redis）
- 测试启用 Celery eager 模式，不需要额外启动 worker 即可验证编排逻辑
- 若要验证真实队列执行，再额外启动 Redis + worker 并通过 UI/API 进行集成测试

## 持续集成（CI）

已内置 GitHub Actions 工作流：`.github/workflows/ci.yml`。

触发时机：

- push 到任意分支
- pull request

CI 执行内容：

1. 安装 `requirements.txt` 依赖
2. 运行 `python -m compileall api.py celery_app.py test.py test_api.py`
3. 运行 `python -m unittest -v`

这样可以在代码合并前自动拦截语法错误与编排逻辑回归问题。

## 运维文档

更多运行与验收细节请参考：`docs/PROJECT_OPERATIONS.md`。

公共 skills 说明请参考：`docs/PUBLIC_SKILLS.md`。

## Windows 常见问题：WinError 5/6

在 Windows 下，Celery 默认 prefork 进程池有时会触发 `billiard` 相关句柄/权限错误（如 WinError 5/6）。

开发环境建议：

```powershell
celery -A celery_app worker --loglevel=info --pool=threads --concurrency=4
```

调试可用：

```powershell
celery -A celery_app worker --loglevel=info --pool=solo
```

生产环境建议优先使用 Linux（含 WSL2、Docker、云主机）运行 worker。

## 后续演进建议

如果你准备从 demo 走向可用系统，建议按这个顺序推进：

1. 任务持久化与追踪（数据库 + 任务表）
2. 鉴权与限流（至少保护 `/api/tasks`）
3. 统一日志与监控（失败告警、耗时统计、队列堆积）
4. 拆分部署（API 与 worker 分离）
5. 在 Linux 环境验证并发模型与稳定性
