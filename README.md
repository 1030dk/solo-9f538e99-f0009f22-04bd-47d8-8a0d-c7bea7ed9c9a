# 渲染农场 · 编号帧批管理（Render Farm Frame Manager）

用 **FastAPI** 管理一批编号帧：样例子进程**并行渲染**出真实帧文件（PNG），
另一个独立子进程在**全局唯一验片槽位**中读取帧文件验片并写出报告。
单帧渲染成功即排队验片；单帧返工产生新轮次后，旧轮即使稍后验过也**不能发布**；
只有每帧的**当前轮**全部验过，才把帧序列打包成新成片并原子替换下载指针；
当前轮失败时，上一版成片始终可下载。

- 启动方式：**Docker Compose**（也可本地 venv 直接跑）
- 提交作业界面：<http://localhost:8000/docs>（Swagger UI）
- 健康检查：<http://localhost:8000/healthz>
- 端到端自测：`scripts/selftest.py`（纯标准库，60 项断言）

---

## 1. 快速开始（Docker Compose，推荐）

```bash
# 在本目录（含 docker-compose.yml 的目录）执行
docker compose up --build -d

# 查看日志 / 健康状态
docker compose logs -f render-farm
curl http://localhost:8000/healthz

# 打开 Swagger 文档，在 POST /api/v1/jobs 里 "Try it out" 提交作业
#   http://localhost:8000/docs
```

数据（SQLite 状态、帧 PNG、验片报告、成片 zip）通过 `./data:/data`
bind mount 持久化到宿主机 `./data/`，容器重建不丢产物。

在容器内运行端到端自测（断言覆盖全部关键流程）：

```bash
docker compose exec -T api python /app/scripts/selftest.py
# 期望结尾：TOTAL=60 PASSED=60 FAILED=0
```

停止：

```bash
docker compose down        # 保留 ./data
docker compose down -v     # 若使用了具名卷（本项目默认只用 bind mount）
```

> 镜像基于 `python:3.12-slim`，构建时从 PyPI 安装 `requirements.txt`
> （fastapi / uvicorn / pydantic，已锁定版本）；两个样例 worker 只用 Python
> 标准库，镜像内无需 ffmpeg / Pillow。

## 2. 在 /docs 提交作业（含延迟 / 失败注入）

`POST /api/v1/jobs` 请求体示例：

```json
{
  "name": "第一批次",
  "frame_count": 4,
  "injection": {
    "render_delay": 0.2,
    "verify_delay": 0.5,
    "render_fail": false,
    "render_fail_frames": [],
    "verify_fail": false,
    "verify_fail_frames": []
  }
}
```

- `frame_count`：生成编号 `1..N` 的帧；也可用 `"frame_numbers": [10, 20, 30]`
  指定任意正整数编号（此时忽略 `frame_count`）。
- `render_delay` / `verify_delay`：样例进程启动后模拟耗时（秒，支持小数）。
- `render_fail: true`：该作业所有渲染进程以退出码 1 失败、不产出帧文件。
- `render_fail_frames: [3]`：仅编号为 3 的帧渲染注入失败。
- `verify_fail: true` / `verify_fail_frames: [2]`：验片进程写出
  `passed:false` 报告并以退出码 3 结束（帧文件本身合法，用于演练“验片失败”）。

提交后接口立即返回作业详情（201），后台随即并行拉起各帧渲染子进程。

### 受理单帧返工

```bash
curl -X POST http://localhost:8000/api/v1/jobs/<job_id>/frames/2/rework \
  -H 'Content-Type: application/json' \
  -d '{
    "note": "第2帧有瑕疵，补做",
    "injection": { "render_delay": 0.1, "verify_delay": 0.2 }
  }'
```

`injection` 为**稀疏覆盖**：未给出的字段继承作业原始注入配置；也可以只注入失败：

```json
{ "injection": { "verify_fail": true } }
```

返工使该帧 `active_round` +1 并立即并行渲染新一轮；旧轮的渲染/验片子进程
不会被强杀（真实农场里旧轮可能仍在跑），但其结果带 `current:false` 标记，
发布判定只看每帧的当前轮。

## 3. API 一览（前缀 `/api/v1`）

| 方法 | 路径 | 作用 |
| --- | --- | --- |
| GET | `/healthz` | 健康检查 + 验片槽位/队列实时状态 |
| GET | `/docs` | Swagger UI（提交作业入口） |
| POST | `/api/v1/jobs` | 创建一批编号帧作业并立即并行渲染 |
| GET | `/api/v1/jobs` | 作业列表（含每状态帧计数、成片轮次） |
| GET | `/api/v1/jobs/{job_id}` | **作业详情：每帧进度、全部历史轮次、事件流、成片列表** |
| POST | `/api/v1/jobs/{job_id}/frames/{number}/rework` | 受理单帧返工（该帧轮次 +1，旧轮失效） |
| GET | `/api/v1/jobs/{job_id}/frames/{number}` | 单帧详情（当前轮 + 历次尝试） |
| GET | `/api/v1/system` | 全局唯一验片槽位占用、PID、队列深度、worker 存活 |
| GET | `/api/v1/jobs/{job_id}/films` | 已发布成片轮次列表 |
| GET | `/api/v1/jobs/{job_id}/film/download` | **下载当前已发布成片**（失败轮不影响旧片） |
| GET | `/api/v1/jobs/{job_id}/films/{round}/download` | 下载指定成片轮次（响应头 `X-Film-Round`） |
| GET | `/api/v1/jobs/{job_id}/films/{round}/manifest` | 成片 manifest（每帧对应轮次与 SHA-256） |
| GET | `/api/v1/attempts/{attempt_id}/frame` | 下载某轮次实际生成的帧 PNG |
| GET | `/api/v1/attempts/{attempt_id}/report` | 读取验片子进程写出的 JSON 报告 |

作业详情里每帧的状态机：

```
pending → rendering → render_failed（终态，可再返工）
                  ↘ 成功 → verify_queued → verifying → verified（终态成功）
                                          ↘ verify_failed（终态，可再返工）
```

作业级派生状态 `status`：`in_progress`（任一当前轮未终态）/
`published`（所有帧当前轮均 `verified` 且已成片）/ `failed`（某当前轮失败；
若已有成片，`published_round` 仍指向上一版）。

## 4. 关键并发与一致性语义

1. **渲染全并行**：每个帧尝试对应一个独立 `sample_render.py` 子进程，
   同一作业的 N 个渲染任务通过 `asyncio.create_subprocess_exec` 同时拉起，
   互不等待。
2. **渲染成功即排队**：渲染进程退出码 0 且 PNG 魔数合法后，立即把该尝试
   放入全局验片队列，不等其他帧。
3. **验片单槽**：全系统只有一个验片消费协程，同一时刻最多一个
   `sample_verify.py` 进程；槽位在子进程 `communicate()` 返回（进程已退出）
   并回收后才清空。`GET /api/v1/system` 可看占用者与 PID。
4. **返工使旧轮失效**：每帧维护 `active_round`；发布条件是“每帧
   `active_round` 对应尝试均为 `verified`”。每次返工改变
   `(帧号, 当前轮)` 签名（`published_signature`），旧轮迟到的验过结果
   不会触发发布；每帧每轮产物在独立目录，旧文件永不覆盖。
5. **验过才替换、失败保旧片**：当前集合全部验过后，才把各帧当前轮 PNG +
   验片报告 + `manifest.json` 打成 `film-r{N}.zip`，经临时文件 +
   `os.replace` 原子落盘，再把作业 `published_round` 指针与签名更新到
   SQLite（同一把 per-job `asyncio.Lock` 与返工受理互斥）。新轮失败时
   指针不动，`/film/download` 继续返回上一版 zip，字节不变。

## 5. 数据与产物布局（`DATA_DIR`，默认 `./data`）

```
data/
  state.db                         # SQLite：jobs/frames/attempts/films/events
  jobs/<job_id>/
    frames/frame-001/round-1/
      frame.png                    # 样例渲染子进程真实生成的 192x128 RGB PNG
      render.log                   # 渲染子进程 stdout/stderr
      verify.log                   # 验片子进程 stdout/stderr
      verify-report.json           # 验片报告（6 项检查 + 校验和）
    frames/frame-001/round-2/ …    # 返工新轮次独立目录
    films/
      film-r1.zip                  # 成片：frames/*.png + reports/*.json + manifest.json
      film-r1.manifest.json
      film-r2.zip …
```

成片 zip 内 `manifest.json` 记录每帧打包时的**尝试轮次**、PNG SHA-256、
验片是否通过，因此可以直接看出成片是“哪一轮的哪些帧”组成的
（混合轮次是合法且被显式记录的：例如第 1 帧已返工到 r2，其余帧仍为 r1）。

## 6. 不使用 Docker 的本地运行

```bash
python3 -m venv /tmp/rfvenv && /tmp/rfvenv/bin/pip install -r requirements.txt
DATA_DIR=/workspace/data-local /tmp/rfvenv/bin \
  python -m uvicorn app.main:app --app-dir /workspace --host 127.0.0.1 --port 8000

# 另一个终端：一键自测（自动起停测试服务，需要 curl）
PYTHON=/tmp/rfvenv/bin/python ./scripts/run_selftest.sh 8000

# 或对已运行的服务跑自测 / curl 演示
BASE_URL=http://127.0.0.1:8000 /tmp/rfvenv/bin/python scripts/selftest.py
BASE_URL=http://127.0.0.1:8000 ./scripts/demo_curl.sh
```

环境变量：`DATA_DIR`（数据目录，默认仓库内 `data/`）、`HOST`、`PORT`、
`SHUTDOWN_GRACE_SECONDS`。

## 7. 仓库结构

```
app/            FastAPI 应用：main 路由 / coordinator 编排 / db 持久化 /
                storage 成片打包 / models 校验 / serialization 视图
workers/        样例子进程：frame_codec(纯标准库 PNG 读写校验)、
                sample_render.py、sample_verify.py
scripts/        selftest.py（60 项端到端断言）、run_selftest.sh、demo_curl.sh
examples/       手动运行 worker 留下的真实帧与验片报告样例
docs/           机器可读自测报告与 curl 演示转录
Dockerfile      python:3.12-slim + 锁定依赖
docker-compose.yml
DELIVERY.md     交付说明：实现内容、实测结果、待补项
```
