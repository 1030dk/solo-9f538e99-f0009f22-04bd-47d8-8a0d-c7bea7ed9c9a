# 交付说明：渲染农场编号帧批管理

日期：2026-12-06 · 分支：`main`（初始提交 `8be9178` 为空树，本交付全部为新增文件，
未执行 git commit——按约定仅在用户要求时提交）。

需求一句话复述：FastAPI 管一批编号帧；样例子进程真生成帧文件，另一进程读帧验片；
帧并行渲染、单帧成功即排队验片；验片全局单槽、进程退出才腾位；单帧返工受理后
旧轮即使验过也不得发布；当前轮验过才替换成片，本轮失败时原成片照常下载；
接口可查每帧进度与成片轮次；Docker Compose 启动、`/docs` 提交、样例进程可设
延迟/失败；交付前自测关键流程并写明本说明。

---

## 一、实现内容

### 1. 技术栈与运行形态

- 后端：**FastAPI 0.115.6 + Uvicorn 0.34.0 + Pydantic 2.10.4**（版本锁定于
  `requirements.txt`，与本地实测 venv 一致）。
- 持久化：**SQLite（标准库 `sqlite3`，WAL）**，表 `jobs / frames / attempts /
  films / events`；所有产物路径以相对 `DATA_DIR` 的相对路径入库，宿主
  `./data` 与容器 `/data` 两种挂载下都能解析。
- 样例 worker：**纯 Python 标准库**（无 Pillow/ffmpeg）。渲染器写出真实
  PNG（签名 + IHDR + 两个 tEXt 元数据块 + IDAT + IEND，192×128 RGB，
  像素图案确定性编码 job/帧号/轮次）；验片器解析 PNG、校验 chunk CRC、
  解压扫描线、校验 SHA-256 与元数据中的 job/帧号/轮次，写出 JSON 报告。
- 容器：`Dockerfile`（`python:3.12-slim`，单 uvicorn worker，`DATA_DIR=/data`，
  内置 healthcheck）+ `docker-compose.yml`（端口 `8000:8000`，
  `./data:/data` bind mount，`restart: unless-stopped`）。

### 2. 核心模块

| 文件 | 职责 |
| --- | --- |
| `app/main.py` | FastAPI 应用、lifespan 建库/启编排器、全部 REST 路由、文件下载与响应头 |
| `app/coordinator.py` | 编排核心：并行渲染任务、全局单槽验片 worker 队列、槽位状态、返工受理、`maybe_publish` 发布守卫、重启对账、优雅关停子进程 |
| `app/db.py` | SQLite schema 与数据访问；尝试状态机常量 |
| `app/models.py` | 请求模型；`InjectionConfig`（延迟/失败注入）与返工稀疏覆盖合并 |
| `app/storage.py` | 目录布局、帧轮签名、成片 zip+manifest 原子打包（tmp+`os.replace`） |
| `app/serialization.py` | 行→API 视图：每帧 active_round/状态/全部历史轮次、作业派生状态、成片信息 |
| `app/config.py` / `app/util.py` | 环境配置、ID/时间戳/日志 tail 工具 |
| `workers/frame_codec.py` | 无依赖 PNG 写入与严格读取校验契约 |
| `workers/sample_render.py` | 渲染子进程入口：`--delay/--fail/--out/--frame-number/--round`，退出码 0/1 |
| `workers/sample_verify.py` | 验片子进程入口：读帧→6 项检查→写报告，通过退出 0、不通过退出 3 |
| `scripts/selftest.py` | 纯标准库端到端自测，60 项断言，含 `/proc` 并发进程采样 |
| `scripts/run_selftest.sh` | 自动起停 uvicorn 并跑自测的宿主脚本 |
| `scripts/demo_curl.sh` | README 中 curl 操作序列的可复现演示 |

### 3. 需求 → 设计落点对照

1. **一批编号帧**：`POST /api/v1/jobs` 收 `frame_count`（默认编号 1..N）或
   显式 `frame_numbers`；`frames` 表以 `(job_id, number)` 唯一。
2. **样例子进程实际生成帧文件 / 另一进程读取验片**：API 用
   `asyncio.create_subprocess_exec` 拉起 `workers/sample_render.py` 与
   `workers/sample_verify.py`；帧是可被 `file`/PNG 解析器识别的真实图片，
   验片报告落盘并可经 `/api/v1/attempts/{id}/report` 读取。
3. **各帧并行渲染、成功即排队**：建作业时为每帧创建 round-1 attempt 并
   各起一个渲染任务（无并发上限）；渲染进程退出码 0 + PNG 魔数校验通过
   即置 `verify_queued` 并 `queue.put`，不等待其他帧。
4. **验片共用一个槽位、进程退出才腾位**：全系统一个 `asyncio.Queue` +
   单一消费协程；`VerifySlot.occupied` 在 spawn 前置位、在
   `proc.communicate()` 返回（进程退出回收）后才 `end()`；
   `GET /api/v1/system` 暴露占用者/ PID / 队列深度。自测用 `/proc/*/cmdline`
   采样证明任意时刻 `sample_verify.py` 进程数最大值为 1。
5. **返工后旧轮即使验过也不能发布**：返工仅把该帧 `active_round+1` 并新建
   独立 attempt/目录；旧尝试照常跑完并落 `verified`，但序列化带
   `current:false`。发布条件为**每帧 active 轮均 verified**，且用
   `signature_for_active(帧号:当前轮,…)` 与作业 `published_signature`
   去重；返工改变签名，旧轮迟到结果不可能触发旧集发布。B 场景实测：返工
   发生在旧 r1 验片运行中，旧 r1 在返工后约 0.8s 才验完，期间
   `published_round=0`。
6. **当前轮验过才替换成片；本轮失败原成片照常下载**：全部当前轮通过后
   才打包 `film-r{N}.zip`（帧 PNG + 验片报告 + manifest），原子 rename 后
   单事务更新 `published_round/signature`；失败路径不触碰指针与旧 zip。
   C 场景实测 verify-fail 与 render-fail 后当前下载与旧片 **SHA-256
   完全一致**；成功恢复后指针切到 r2（响应头 `X-Film-Round: 2`），
   `/films/1/download` 旧轮仍可下载。
7. **查每帧进度与成片轮次**：`GET /api/v1/jobs/{id}` 返回每帧
   `active_round/status/active_attempt/attempts[]`（含 PID、退出码、
   各阶段时间戳、错误、产物 URL）、`published_round`、`films[]` 与事件流；
   另有单帧接口与作业列表摘要。
8. **Docker Compose + /docs + 延迟/失败**：`docker-compose.yml` +
   `Dockerfile`；FastAPI 自带 `/docs`（实测 200 且 OpenAPI 含全部关键路由）；
   注入参数在作业级 `injection` 与返工稀疏覆盖中均可设置，且能按帧号定向
   失败。
9. **交付前核对与自测**：见第二、三节。

### 4. 并发与一致性要点

- 所有 DB 访问在单一事件循环线程内以短同步语句完成（单连接 +
  `check_same_thread=False` + WAL），无跨线程竞争。
- 发布与返工受理共用 per-job `asyncio.Lock`，check-then-publish 与
  轮次推进互斥；打包在锁内同步完成（样例帧每帧约 68KB，百帧量级耗时
  几十毫秒），保证“判定→打包→指针切换”对返工原子。
- 成片与 manifest 均写临时文件再 `os.replace`；下载端永远读到完整文件。
- 关停时取消 worker/渲染任务并 terminate/kill 全部子进程；实测 SIGTERM
  停服后无 `sample_*` 孤儿进程。
- 启动对账：把上次遗留的 `pending/rendering/verify_queued/verifying`
  尝试标记为 `interrupted` 并写事件，避免状态永久卡在“进行中”；随后对
  每个作业尝试一次补偿发布。

---

## 二、实测结果（本沙箱真实执行）

### 1. 环境与方式

- 工作目录 `/workspace`（git 仓库，初始提交为空树）；宿主 Python 3.11.2
  （Debian），无系统 pip/ensurepip，已用 get-pip 在 `/tmp/rfvenv`
  引导 pip 并安装与 `requirements.txt` 一致的
  fastapi 0.115.6 / uvicorn 0.34.0 / pydantic 2.10.4（另装 pyflakes）。
- 本沙箱**没有 docker / podman / docker socket，也无 sudo**，因此
  `docker compose up --build` 无法在此环境实际执行（见待补项 1）；
  改为：PyYAML 解析校验 compose、用锁定依赖的 venv 按容器内相同的
  uvicorn 命令真实启动服务并跑全部端到端流程；worker 脚本也在同一
  Python 下直接验证。

### 2. 静态与语法核对

- `python -m compileall app workers scripts` → **COMPILE OK**。
- `pyflakes app workers scripts` → **PYFLAKES CLEAN**（已清理全部未用
  导入/变量）。
- `docker-compose.yml` 经 `yaml.safe_load` 解析：服务
  `render-farm`、`ports ['8000:8000']`、`volumes ['./data:/data']`、
  build context `.` / `Dockerfile`、healthcheck 正常。
- `GET /docs` → 200（Swagger UI）；`/openapi.json` 包含全部关键路由；
  未知作业 → 404；`frame_count:0` → 422。

### 3. 样例子进程单独实测（证据文件 `examples/`）

```
sample_render.py --job-id demo-job --frame-number 7 --round 1
  → rc=0；examples/frame-007-r1.png，68599 字节
  → file: PNG image data, 192 x 128, 8-bit/color RGB, non-interlaced
sample_verify.py（同帧、身份一致）
  → rc=0；6 项检查全 PASS（chunks/CRC、scanline SHA-256、
    job/frame/round 元数据、尺寸），写出 verify-report-frame-007-r1.json
验片时 --round 2（与帧内 r1 不符）→ rc=3
验片 --fail 注入 → rc=3，报告 {"passed": false, ... injected_failure}
渲染 --fail 注入 → rc=1，且目标帧文件不存在
```

自测过程中发现并修复了两个真实缺陷：① 编解码两端校验和口径不一致
（渲染端对含滤波字节的扫描线取哈希、验片端去滤波后取哈希），已统一为
对 IDAT 解压后的完整扫描线校验；② `attempts` 插入 SQL 占位符比列多一个
（`15 values for 14 columns`），已修正为 14 个占位符并加了“空帧集不得
发布”防护。

### 4. 端到端自测：60/60 全部通过

命令（最终代码、全新数据目录、runner 自动起停服务）：

```bash
PYTHON=/tmp/rfvenv/bin/python \
DATA_DIR=/workspace/data-cert \
SELFTEST_REPORT=/workspace/data-cert/selftest-report.json \
  bash /workspace/scripts/run_selftest.sh 8014
# RUNNER_EXIT=0
# TOTAL=60 PASSED=60 FAILED=0
```

机器可读报告已归档：`docs/selftest-report.json`
（`{"total":60,"passed":60,"failed":0}`）；完整控制台日志归档于
`docs/selftest-run.txt`（含每条断言与关键时序/进程采样细节）。
同一脚本此前在 8012/8013 端口各干净跑过一次，均 60/60。
交付前最后一道闸门还按 Dockerfile 的 CMD 原样启动
（`python -m uvicorn app.main:app --host 127.0.0.1 --port 8000`，
全新 `DATA_DIR=/tmp/rf-dockerlike`），对默认 `BASE_URL` 再跑一次
`scripts/selftest.py`：**SELFTEST_EXIT=0，TOTAL=60 PASSED=60 FAILED=0**；
停止后无子进程残留。

关键断言实测值（最后一次运行）：

- **A 并行渲染**：4 帧各注入 `render_delay=0.8`；接口时间戳区间扫描得
  `max_overlap=4`，渲染阶段墙钟 `span=0.89s`（若串行 4×0.8s 至少 3.2s）；
  4 帧全部 `verified`；成片 r1 zip 合法，manifest 4 帧均 round 1，
  zip 内 PNG 的 tEXt 元数据逐帧正确；`/attempts/{id}/frame` 返回
  `image/png` 且魔数正确；报告端点 `passed=true`、6 项检查。
- **B 返工与旧轮验片并发（核心场景）**：3 帧、`verify_delay=1.0`；
  轮询到槽位被帧 1 的 r1 验片占用（`pid=1110, round=1`）后立即对帧 1
  发起返工（新轮 `render_delay=0.2/verify_delay=0.2`）。返工响应后
  立刻查槽：仍是**同一 pid 1110、round 1 占用中**——旧轮验片确实还在跑。
  时间戳：返工受理 `2026-12-06T03:22:52.416006+00:00`，旧 r1 验片完成
  `03:22:53.450781`（晚于返工）；随后断言旧 r1 已 `verified` 的时点
  作业 `published_round=0、films=0`（旧集未发布）。待队列中另两条 r1
  （各 1s）与新 r2（0.2s）依次完成后，作业发布本片第 1 轮：manifest 中
  被返工帧 `attempt_round=2`、其余两帧 `=1`；zip 内 r2 PNG 元数据
  `frame=1,round=2`；r1 与 r2 帧文件 SHA-256 不同。`/proc` 30ms 采样
  全程 `max_concurrent=1`，顺序观测到验片 PID
  `[1110, 1113, 1114, 1115]`（四个进程串行、退出才换槽）。事件流包含
  `job_created / render_ok / rework_accepted / verify_ok / film_published`。
- **C 失败保旧片 + 替换 + 渲染失败**：基线 r1 发布后保存当前下载字节；
  对帧 2 返工并注入 `verify_fail` → 活跃尝试 `verify_failed`，错误为
  `injected verification failure (--fail)`，报告 `passed=false`；
  作业 `published_round` 仍为 1、状态 `failed`；当前下载响应头
  `X-Film-Round: 1` 且字节与基线**逐字节相同**。再次对帧 2 成功返工
  （该帧到 active round 3）→ `published_round=2`、状态 `published`，
  新下载头 `X-Film-Round: 2`、字节不同；manifest 为
  `帧1→r1、帧2→r3`；`/films/1/download` 旧片仍与原哈希一致；
  成片列表 `[1,2]`。再对帧 1 注入 `render_fail` 返工 →
  `render_failed`（错误优先取自子进程 stderr 的
  `[sample_render] ERROR: injected render failure (--fail)`），
  `published_round` 仍为 2，当前下载与 film-r2 字节一致。
- **D 列表/系统**：`GET /api/v1/jobs` count=3 且含三个自测作业；
  `/api/v1/system` 的 `verify_worker_alive=true`、槽位空闲、队列 0。
- **负向用例**：未知作业 404、未知帧返工 404、非法 `frame_count=0` 422。

### 5. curl 演示实测（README 命令逐条验证）

`scripts/demo_curl.sh` 对 8020 端口服务运行，`DEMO_EXIT=0`，转录归档
`docs/demo-curl-transcript.txt`。其中哈希直接证明保旧片语义：

```
首次成片 r1 下载：x-film-round: 1
  sha256 24316b24c2db48e002e81e5e6585715962bfb8bba404424fbe2da93f149cc4df
帧2 注入验片失败返工后，当前下载：x-film-round: 1
  sha256 24316b24c2db48e002e81e5e6585715962bfb8bba404424fbe2da93f149cc4df  ← 完全一致
帧2 成功恢复返工后，当前下载：x-film-round: 2
  sha256 1683270bc6597fb4fe3567d5f3742222d2f5fd227c5919545bbd575061b2e3bf  ← 已替换
  帧状态：frame1 r1 verified / frame2 active_round=3 verified / frame3 r1 verified
```

### 6. 进程与清理核对

- 自测 runner 与演示服务均通过脚本 trap / 按日志 PID 发 SIGTERM 停止；
  uvicorn lifespan 正常执行 coordinator 关停；停止后
  `ps` 扫描无 `uvicorn app.main`、无 `sample_render/verify.py` 残留。
- `git status --short` 仅显示新增目录/文件（`.dockerignore`、
  `.gitignore`、`Dockerfile`、`docker-compose.yml`、`README.md`、
  `DELIVERY.md`、`app/`、`workers/`、`scripts/`、`docs/`、`examples/`、
  `requirements.txt`）；`data*/`、`*.log`、`__pycache__` 已被
  `.gitignore`/`.dockerignore` 排除。

---

## 三、待补项 / 已知限制

1. **未在本沙箱实际构建/运行 Docker Compose**：环境无容器运行时与
   权限。已完成 compose YAML 校验、Dockerfile 审查、依赖版本对齐的
   本地真实运行与 60 项 E2E；首次在有 Docker 的机器上执行
   `docker compose up --build` 时需能访问 PyPI 拉取锁定依赖（worker
   本身零第三方依赖）。建议交付后在目标环境补一次
   `docker compose up --build` + `docker compose exec render-farm python
   /app/scripts/selftest.py` 的冒烟记录。
2. **单槽是进程内实现，要求 API 单 worker**：Docker CMD 已固定
   单 uvicorn worker；若用 `--workers N` 或多副本部署，每个进程各有
   一条队列/一个槽，会破坏“全局一个验片槽”。横向扩展需把队列与槽位
   外部化（SQLite/Redis 队列 + 分布式锁 + 独立验片 worker），这是
   下一步最主要的架构演进点。
3. **重启不重放内存队列**：状态在 SQLite，但待验队列与子进程不跨重启；
   启动时在途尝试统一标记 `interrupted`，需对受影响帧重新发起返工
   （接口已支持随时返工）。可补“启动时把 `verify_queued` 重新入队、
   `rendering` 按产物存在性决定重渲染/重验”的恢复策略。
4. **成片格式为帧序列 zip + manifest**（样例目标是“帧文件”管理与验片，
   未引入 ffmpeg）；若需要可直接播放的 mp4/mov，可在发布装配阶段加
   ffmpeg 子进程把当前帧序列编码，并把“编码成功”纳入发布条件。
5. **无鉴权/多租户/配额/取消接口**：面向内网演示与评测；注入延迟上限
   600s。当前设计刻意不杀旧轮进程以真实复现“旧轮验片可能还在跑”，
   若需要可加 `POST /jobs/{id}/cancel` 终止指定尝试子进程并置
   `cancelled`。
6. **全局验片槽跨作业共享**：这是对“验片共用一个槽位”的直译；多作业
   并发时验片吞吐串行，渲染仍完全并行。若后续要求“每作业一个槽”或
   槽位可配置，可在队列项上加 scope 并引入多个槽 worker。
7. **测试为端到端脚本而非 pytest 套件/CI**：`scripts/selftest.py`
   自带时序轮询与 `/proc` 观测，本机连续多次运行稳定 60/60；在极度
   过载的共享 CI 上个别基于 1s 延迟的时序断言可能需要放宽超时或用
   更确定性的同步钩子（如槽位占用回调）替代睡眠窗口。
8. **未做提交**：按环境约定“仅在用户要求时 commit”，所有改动目前在
   工作区；需要的话可按仓库规范创建提交（提交信息将附
   `Co-Authored-By: Claude Code <noreply@anthropic.com>`）。

---

## 四、复现实验的最短路径

```bash
# 方式 A：Docker（目标机器）
docker compose up --build -d
open http://localhost:8000/docs
docker compose exec -T render-farm python /app/scripts/selftest.py

# 方式 B：本机 venv（本交付实际采用的验证方式）
python3 -m venv /tmp/rfvenv
/tmp/rfvenv/bin/pip install -r requirements.txt
PYTHON=/tmp/rfvenv/bin/python ./scripts/run_selftest.sh 8000
# 期望：TOTAL=60 PASSED=60 FAILED=0
```

---

# 五、返工发布链路修复（2026-12-06 第二轮返工）

## 5.1 这次要修的问题（复述）

返工成片**已列入历史**（`films` 表已有该行、`film-rN.zip` 已在卷上）、
而**当前下载指针** `jobs.published_round` 还停在上一版时，服务一旦中断，
旧逻辑重启后会把**同一组帧轮次再发一版**（新增一个同签名的 `film-rN+1.zip`
并把指针切到重复版）。要求：

1. 新成片列入历史时，按版下载（`/films/{round}/download`）与当前下载
   （`/film/download`）必须同时生效；
2. 沿用原数据卷（`./data:/data`）与原 API；已入历史的成片保留版号与
   ZIP 字节，不得重编号/删除/重打；
3. 待恢复成片若仍对应“每帧已验过的当前轮”，重启后应设为当前版；
4. 只要其中一帧之后又受理了返工，这份成片只保留按版号下载，不得提升；
5. ZIP 已落盘但历史无记录时，可核对后续发，也可重打；
6. 重复重启不得为同一组帧轮次再发一版；恢复失败时上一版照常下载，
   作业详情可查原因；
7. Docker Compose 启动、`/docs` 查成片并下载；自测正常发布与两处中断
   后的恢复。

## 5.2 修复前先复现（真实执行，非推断）

用独立驱动脚本（`/tmp/repro/run_repro.py` + `seed_orphan.py`，不入仓库）
在全新 `DATA_DIR` 上：API 建 2 帧作业并发布 r1 → 停服 → 用本项目
`app.db/app.storage` + 真实 worker 子进程播种“旧非原子链路崩溃窗口”状态
（帧 1 补到 round-2 且真实验过，按 `1:2,2:1` 打包 `film-r2.zip` 并插入
`films` 历史行，但**不**更新 `jobs` 指针，指针仍为 r1 / 签名 `1:1,2:1`）
→ 用**修复前代码**重启。实测：

```
SEEDED_ORPHAN job-6a97b57bf958 sig=1:2,2:1 zip_sha=200b8bdd9facdea9…
POINTER_STILL 1 1:1,2:1
AFTER RESTART (pre-fix code): published_round= 3 films=[1,2,3]
  DB film round 2 sig=1:2,2:1 sha=200b8bdd9facdea9…   # 历史里的原片
  DB film round 3 sig=1:2,2:1 sha=f3434989c2dc7f2d…   # 重启重复打出的同集新片
  DB job pointer 3 1:2,2:1
```

根因有两层：

- 发布时 `db.create_film()` 与 `db.set_job_published()` 是**两次各自提交**
  的写事务，中间崩溃就会留下“历史有新版、指针指旧版”；
- 重启补偿 `maybe_publish` 的去重只比对 `jobs.published_signature`，
  且新版本号取 `max(published_round, 已存在 film rounds)+1`——孤儿 r2
  已在历史里，于是给同一签名分配 r3 并重新打包。签名身份在 `films` 行里
  本来就有，却没有被用于幂等判定。

## 5.3 修复设计（改动文件）

| 文件 | 改动 |
| --- | --- |
| `app/db.py` | 新增 `Database.publish_film_atomic()`：**一个事务**内插入 `films` 行并更新 `jobs.published_round/published_signature`（失败 rollback）；新增 `list_films_by_signature()` 按帧轮次签名查历史片。schema 未变，旧 `state.db` 直接沿用。 |
| `app/storage.py` | 新增 `inspect_film_archive()`（zip `testzip` CRC、manifest 格式、每帧归档字节 SHA-256 与 manifest 记录一致、帧齐全）、`list_unrecorded_film_zips()`（有 zip 无历史行的孤儿包）、`list_film_zip_rounds()`、`cleanup_tmp_film_files()`（清 `*.tmp-*` 半成品）、`discard_film_artifacts()`、`film_manifest_path()`；manifest 格式常量复用。 |
| `app/coordinator.py` | 重写发布链 `maybe_publish(job_id, startup=...)` 为四步幂等链：① 计算全部帧**活动轮**签名并判定是否全部 `verified`（未就绪且为启动对账时，`_diagnose_unpointered_films()` 对“版号 > 当前指针”的历史片逐帧比对轮次/状态，写 `film_recovery_skipped` 事件说明为何不能提升）；② 历史已有同签名片 → `_ensure_current_pointer()` 只对账指针（指针在旧版则提升最高匹配版，发 `film_recovered` 事件），**绝不新建**；③ 否则扫描无历史记录的孤儿 zip，核对通过则 `publish_film_atomic` 补登+切指针、**沿用原 ZIP 字节**（sidecar manifest 缺失时从 zip 内 manifest 重建），损坏/签名不符则删除孤儿并走重打（`film_orphan_rebuilt` 事件）；④ 都没有才打包，版号取 `max(指针, 历史版号, 磁盘 zip 版号)+1`，打包后原子提交，成功发 `film_published`。`start()` 在中断对账后对每个作业执行 `cleanup_tmp_film_files` + `maybe_publish(startup=True)`，且**每个作业的恢复包在独立 try/except 中**：单个作业对账异常只记 `film_recovery_error` 事件与日志，不阻断 API 启动，其他作业与该作业的上一版下载不受影响。新增测试钩子 `RF_CRASH_AFTER=zip_built`：ZIP 落盘后、事务前 `os._exit(137)`。 |
| `app/main.py` | 按版下载/manifest 路由模板参数由 `{round_}` 改为 `{round}`，与 README/任务表述及 OpenAPI 一致；**具体 URL 不变**（`/films/2/download` 照常）。 |
| `scripts/recovery_test.py`（新增，943 行，纯标准库 HTTP/进程控制 + 复用 `app.db/app.storage` 播种） | 78 项断言的崩溃恢复专项：自管多个 uvicorn（独立 `DATA_DIR`/端口/进程组，SIGTERM/SIGKILL 收尾），覆盖 R0 正常发布+`/docs`+两次重启幂等；R1 钩子硬中断“ZIP 有/历史无”→核对采纳且字节一致→再重启稳定；R1b 更窄窗口（ZIP 已 rename 但 sidecar manifest 未写）→从 zip 内 manifest 重建 sidecar 后采纳；R2 播种“历史 r2/指针 r1”→重启提升 r2、字节保留、无 r3、反复重启无同签名重复行；R3 孤儿 r2 对应帧已再返工到 r3 且验片失败→r2 仅按版下载且字节不变、当前 r1 字节不变、事件含 `film_recovery_skipped` 原因，随后 API 成功返工发 r3、r2 仍按版保留、重启稳定；R4 后续返工 r3 已验过→启动直接发新片 r3、孤儿 r2 不被提升且字节保留；R5 损坏孤儿 zip→核对失败移除并重打同版号 r2。报告写 `docs/recovery-report.json`。 |
| `scripts/run_recovery_test.sh`（新增） | 一键跑恢复专项，默认报告 `docs/recovery-report.json`、数据根 `/tmp/rf-recovery`。 |
| `README.md` | 增补第 4.6 条“发布链路崩溃安全、重启幂等”完整语义、Docker/本地运行恢复测试命令、`/docs` 查片下载说明、仓库结构更新。 |
| `docs/` | 新增 `recovery-report.json`（78/78）、`recovery-run.txt`（完整通过日志）、`live-walkthrough.txt`（:8000 实测记录）、`selftest-live-run.txt`（对 :8000 跑的 60 项）；刷新 `selftest-report.json`/`selftest-run.txt`（最终代码 60/60）与 `demo-curl-transcript.txt`（修复后 :8000 实测转录）。 |

设计上刻意**没有**给 `films(job_id, signature)` 加唯一索引：修复前的 buggy
卷里可能已经存在同签名的重复历史行，而需求要求“已列入历史的成片须保留版号
和 ZIP 字节”，故幂等放在应用层（同签名只对账/采纳，不再插入），所有历史行
与文件都保留、仍可按各自版号下载。

## 5.4 实测结果（本沙箱真实执行）

环境：宿主 Debian Python 3.11.2（无 pip/ensurepip，经 get-pip 装用户级 pip
后按 `requirements.txt` 安装 fastapi 0.115.6 / uvicorn 0.34.0 / pydantic
2.10.4，并装 pyflakes）；**仍无 docker / podman / docker.sock / sudo**
（`/usr/local/bin/docker-entrypoint.sh` 是 Node 镜像入口，与容器运行时无关），
故 Docker Compose 无法在本沙箱实际起栈（见待补 1），改为按 Dockerfile CMD
原样在 `0.0.0.0:8000`、`DATA_DIR=/workspace/data`（即 compose 的
`./data:/data` 宿主侧）真实起服验证。

- 静态：`python -m compileall app workers scripts` → COMPILE OK；
  `python -m pyflakes app workers scripts` → **exit 0 无告警**。
- **修复后同一复现脚本**（播种 R2 状态后重启）：
  ```
  SEEDED_ORPHAN … sig=1:2,2:1 zip_sha=757cd3774d2defa8…
  POINTER_STILL 1 1:1,2:1
  AFTER RESTART (fixed code): published_round= 2 films=[1,2]
    DB film round 2 sig=1:2,2:1 sha=757cd3774d2defa8…   # 原字节，未重打
    DB job pointer 2 1:2,2:1
  ```
  重复版消失，孤儿被提升为当前，ZIP SHA 与播种文件逐字节一致。
- **恢复专项 `scripts/recovery_test.py`：TOTAL=78 PASSED=78 FAILED=0**
  （`docs/recovery-report.json`、`docs/recovery-run.txt`，最终代码那次运行）。关键实测值：
  - R1 硬中断：钩子触发后服务进程 `rc=137`；崩溃点磁盘有
    `films/film-r1.zip`（本轮 hash `9b47c0efc257c591…`）+ sidecar manifest，DB
    `films=[]`、指针 0；重启后采纳，当前/按版下载头 `X-Film-Round: 1`、
    `X-Film-Sha256=9b47c0ef…` 与孤儿文件**完全相同**（未重打），事件含
    `film_recovered`“核对通过…未重打”；第二次重启历史仍 `[1]`、签名行 1 条、
    字节不变。
  - R1b 窄窗（删除 sidecar 模拟 zip rename 后、manifest 写入前崩溃）：
    `inspect_film_archive` 对孤儿 zip 全项核对通过（签名 `1:1,2:1`）；重启后
    sidecar 从 zip 内 `manifest.json` 重建且签名/版号一致，原 ZIP 字节
    `272030ae4e1115f8…` 原样成为当前 r1。
  - R2 历史孤儿：提升后当前 r2 服务字节 `c34212e4c5a8e90e…` == 播种 r2 hash；
    r1 仍可按版下载且 hash 不变；再重启两轮后 DB 轮次 `[1,2]`、
    `sig_counts={'1:1,2:1':1,'1:2,2:1':1}`（无同签名重复行）。
  - R3 过期孤儿+失败新轮：重启后作业 `status=failed`、指针仍 1；当前 r1
    字节与基线一致；`/films/2/download` 200 且字节 `2cdd16140c5abe6d…` == 播种
    r2；作业事件中查到 `film_recovery_skipped`：
    “成片 r2 已列入历史…帧 1: 该成片记录 round 2，返工后当前活动轮为
    round 3（verify_failed）…仅保留按版号下载 …/films/2/download…
    当前下载继续指向 r1（上一版，照常下载）”。随后 API 成功返工（活动
    r4）→ 发布 film r3（manifest 帧1=attempt_round 4、帧2=1）；r2
    仍按版下载且字节不变；重启后轮次稳定 `[1,2,3]`、当前 r3 字节稳定。
  - R4 过期孤儿+已验新轮：启动对账直接发布新片 r3（manifest 帧1 r3），
    历史 `[1,2,3]`，r2 按版字节保留，且事件流中**没有**
    `film_recovered` 提升 r2 的记录。
  - R5 损坏孤儿：写入垃圾 `film-r2.zip`（无历史行）→ 重启后核对失败、
    移除并重打，历史恰为 `[1,2]`（复用 r2 版号，未产生 r3），新 zip
    `testzip()` 完好、manifest 签名 `1:2,2:1`，事件含
    `film_orphan_rebuilt`。
  - R0：`GET /docs` 200 含 swagger 标记；`/openapi.json` 含
    `/api/v1/jobs/{job_id}/films/{round}/download|manifest`；正常 r1
    当前/按版字节一致、`X-Film-Sha256` 与正文一致；两次重启后历史恒 `[1]`、
    字节不变。
- **原 60 项端到端自测在修复后代码上仍 60/60**：
  - `run_selftest.sh`（全新 `data-cert`，端口 8014）：
    `TOTAL=60 PASSED=60 FAILED=0`，报告已刷新到 `docs/selftest-report.json`、
    日志 `docs/selftest-run.txt`；
  - 对 :8000 常驻等价服务（`/workspace/data` 卷）直接跑
    `BASE_URL=http://127.0.0.1:8000 python3 scripts/selftest.py`：
    `TOTAL=60 PASSED=60 FAILED=0`（`docs/selftest-live-run.txt`）。
- **:8000 真实 /docs + curl 演示 + 重启核对**（`docs/live-walkthrough.txt`、
  `docs/demo-curl-transcript.txt`、`docs/selftest-live-run.txt`，均为最终代码
  那次运行归档）：`demo_curl.sh` `DEMO_CURL_EXIT=0`，对 :8000 常驻服务跑
  `selftest.py` 为 `TOTAL=60 PASSED=60 FAILED=0`；curl-demo 作业
  `job-e9c266d8b31f` 首次 r1 与帧2 验片失败后当前下载 `x-film-round: 1` 且
  SHA 均为 `1319fd6a23deaa6a6ed124a632ccd111938ce134d1a3cebb7744642eb347665e`
  （保旧片逐字节一致）；成功返工后当前 `x-film-round: 2`、SHA
  `0accc1e3afc0565911bf3fe785456a746ea591bc097db5ccafb6235791b368c5`。
  随后 **SIGTERM 停服、用同一 `DATA_DIR=/workspace/data` 重启**：作业
  `published_round=2`、`films=[(1,208201),(2,208183)]`；重启后当前下载
  与 `/films/2/download` 的 SHA 仍为 `0accc1e3…368c5`，`cmp` 证明当前 r2 与
  按版 r2 重启前后逐字节相同；`/films/1/download` 200（`1319fd6a…7665e`）。
  收尾 trap 停服后 `ps` 无 `uvicorn app.main`/`sample_*` 残留，端口释放。
  该 `/workspace/data` 即 compose 的 `./data:/data` 宿主卷，内含本次演示与
  自测作业的完整 SQLite/帧/成片，`docker compose up` 后可直接在 `/docs` 查片。
- 重启后 `docs/recovery-run.txt` 对应的全部临时服务日志中，除测试钩子
  主动打印的 `RF_CRASH_AFTER … simulated hard interruption` 一条 ERROR 外，
  无任何 Traceback/异常。

## 5.5 待补事项 / 已知限制（更新）

1. **本沙箱仍无容器运行时，`docker compose up --build` 未在本机实际执行**
   （与首轮交付相同限制；compose YAML 已用 PyYAML 校验，Dockerfile 仅
   `COPY app/workers/scripts`，新增 `recovery_test.py` 会随镜像复制）。
   在有 Docker 的目标机器上请补跑并把记录归档：
   ```bash
   docker compose up --build -d
   curl -s http://localhost:8000/healthz
   docker compose exec -T render-farm python /app/scripts/selftest.py        # 期望 60/60
   docker compose exec -T render-farm python /app/scripts/recovery_test.py   # 期望 78/78
   # 浏览器开 http://localhost:8000/docs，查作业 films[] 并下载当前/按版成片
   docker compose down
   ```
   宿主已用与 Dockerfile 相同的 uvicorn CMD、锁定依赖版本和相同 bind-mount
   布局完成等价真跑（Python 3.11 宿主 vs 镜像 3.12；所用语法/依赖均兼容，
   worker 零第三方依赖）。
2. **本轮只修发布链路的中断恢复**：启动时仍把在途的
   `pending/rendering/verify_queued/verifying` 尝试标记 `interrupted`，
   不重放内存验片队列、不按产物存在性续跑渲染（首轮待补项 3 仍在）。
   本次两处中断测试都发生在“所有当前轮已 `verified`”的发布窗口，正是本轮
   需求范围；若中断发生在渲染/验片途中，仍需对受影响帧重新返工（接口支持）
   或后续做队列/产物级恢复。
3. `RF_CRASH_AFTER=zip_built` 是仅用于恢复测试的硬中断钩子，生产/演示
   不设置该环境变量时完全不触发；`recovery_test.py` 默认用
   `/tmp/rf-recovery` 与 8031+ 端口自管服务，不影响 8000 主服务与
   `./data` 卷。
4. 对修复前 buggy 版本可能已产生的“同签名多历史行”旧卷，新逻辑保留全部
   版号/ZIP 字节且不再新增重复；指针若已在重复版上则保持，若停在旧版则
   提升最高匹配版。未做历史去重/合并（受“保留版号和 ZIP 字节”约束）。
5. 测试仍为端到端脚本而非 pytest/CI；恢复脚本含真实进程起停与秒级轮询，
   极端过载 CI 上可经 `RECOVERY_PORT_BASE`/超时环境调整（当前轮询超时
   30–45s）。
6. 按仓库约定**未执行 git commit**；所有修改与新增文件均在工作区
   （`app/`、`scripts/recovery_test.py`、`scripts/run_recovery_test.sh`、
   `README.md`、`DELIVERY.md`、`docs/` 证据）。需要提交时可按规范创建，
   提交信息将附 `Co-Authored-By: Claude Code <noreply@anthropic.com>`。

