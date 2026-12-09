# 离线检定站 · 压力探头校准表归档 API（单实例）

离线检定站向检测台下发压力探头校准表。本服务按**探头号**归档校准表：

- 检定员按探头号上传校准表，**落盘并提交后返回版号**；
- 检测台下载某探头**最新已提交**的校准表；
- 断电/强停重启后，自动舍弃未提交的半写表，并重建每个探头最新版的可用性状态；
- 最新已提交表**正文损坏**（校验和不符/文件缺失）时，即使上一版完好，也把**该版标记为「待复检」**并拒绝下发（不自动回退旧版）；其他探头照常读写；
- 复检后上传新表即恢复下发；
- 检定员可回收旧版磁盘占用，回收可以后台进行、**期间仍能提交新表**；
- 回收过程中被强停再启动，**已提交的新表与待复检状态都保留**，回收幂等续做；
- 一条 `docker compose up -d --build` 即可启动。

> 仅使用 Python 标准库，镜像基于 `python:3.11-slim`，构建期不需要 pip 安装依赖。

---

## 快速开始（Docker Compose，推荐）

```bash
cd /workspace
docker compose up -d --build          # 构建并启动（首次约拉取基础镜像）
docker compose ps                      # 健康状态
curl -sS http://localhost:8000/healthz # {"status":"ok", ...}
```

- 服务监听宿主 **8000** 与 **8080** 两个端口（容器内同一进程双监听，Compose 均已发布）。
- 数据持久化在绑定挂载 **`./data` → `/data`**：容器重建/重启/强停都不丢数据。
- 常用运维命令：

```bash
docker compose logs -f calibration-api   # 看日志（含启动恢复报告）
docker compose restart                   # 优雅重启（SIGTERM）
docker compose kill                     # 模拟断电式强停（SIGKILL）
docker compose up -d                    # 强停后重新启动（自动恢复）
docker compose down                     # 停止并移除容器（保留 ./data）
```

本地没有 Docker 时也可直接运行（Python 3.11+）：

```bash
DATA_DIR=./data python3 app/server.py
# 或指定端口：LISTEN_PORTS=8000 DATA_DIR=/tmp/cal-data python3 app/server.py
python3 app/server.py --healthcheck     # 容器 HEALTHCHECK 所用的探活命令
```

---

## API 一览

所有路径同时支持：

- 原路径，如 `/probes/P-001/calibrations/latest`
- 带版本前缀：`/api/v1/probes/...` 与 `/api/probes/...`

根路径 `GET /` 返回机器可读的接口目录；`GET /docs` 是中文 HTML 使用页；`GET /openapi.json` 是 OpenAPI 描述。

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/healthz` | 健康检查（含本次启动恢复报告） |
| GET | `/` · `/docs` · `/openapi.json` | 接口目录 / 中文文档 / OpenAPI |
| GET | `/probes` | 全部探头及最新版下发状态 |
| GET | `/probes/{probe_id}` | 探头档案与全部版本元数据 |
| GET | `/probes/{probe_id}/status` | **最新版完整性/待复检状态（机器可读，始终 200）** |
| POST | `/probes/{probe_id}/calibrations` | **上传校准表，提交后返回版号（201）** |
| GET | `/probes/{probe_id}/calibrations` | 版本清单（校验/生命周期/回收状态） |
| GET | `/probes/{probe_id}/calibrations/latest` | **下载最新已提交表；损坏 → 409 `PENDING_REINSPECTION`** |
| GET | `/probes/{probe_id}/calibrations/{version}` | 下载指定版本（`1`、`v1`、`V000001` 均可） |
| POST | `/probes/{probe_id}/reclaim` | 按策略回收旧版（同步或 `async:true` 后台） |
| DELETE | `/probes/{probe_id}/calibrations/{version}` | 回收单个旧版（最新版受保护，409） |
| GET | `/jobs/{job_id}` · `/reclaims` | 回收作业进度 / 作业列表 |

兼容别名（节选）：`POST /calibrations?probe_id=P-001`、`POST /calibrations`（JSON 体内带 `probe_id`）、
`GET /calibrations/latest?probe_id=P-001`、`GET /calibrations/P-001/latest`、
`GET /probes/P-001/latest`、`GET /download/P-001`、`POST /probes/P-001/upload`。

### 1) 上传校准表 → 返回版号

支持三种请求体，服务端都在落盘后做 SHA-256 并在提交记录中保存：

```bash
# ① 原始字节（检测台/检定员最常用；--data-binary 保留字节）
curl -sS -X POST http://localhost:8000/probes/P-001/calibrations \
  --data-binary @P-001_cal.csv \
  -H 'Content-Type: text/csv'

# ② JSON 文本（UTF-8）或 base64 二进制
curl -sS -X POST http://localhost:8000/probes/P-001/calibrations \
  -H 'Content-Type: application/json' \
  -d '{"content":"probe,point,value\nP-001,0,0.00\n","note":"首次检定"}'

curl -sS -X POST http://localhost:8000/probes/P-001/calibrations \
  -H 'Content-Type: application/json' \
  -d '{"probe_id":"P-001","content_base64":"<base64>"}'

# ③ multipart 表单文件
curl -sS -X POST http://localhost:8000/probes/P-001/calibrations \
  -F 'file=@P-001_cal.csv' -F 'note=复检新表'
```

成功响应（`201 Created`）：

```json
{
  "ok": true,
  "probe_id": "P-001",
  "version": 2,
  "version_id": "P-001@2",
  "status": "committed",
  "sha256": "9f2c…e1",
  "size": 1284,
  "content_type": "text/csv",
  "committed_at": "2026-12-09T03:10:00Z",
  "version_url": "/api/v1/probes/P-001/calibrations/2",
  "latest_url": "/api/v1/probes/P-001/calibrations/latest",
  "status_url": "/api/v1/probes/P-001/status"
}
```

可选请求头 `X-Checksum-Sha256: <hex>`（或 query/JSON 字段 `sha256`）让服务端复核客户端校验和，不一致返回 `400 checksum_mismatch` 且不产生版本。

### 2) 检测台下载最新已提交表

```bash
curl -sS -D headers.txt -o P-001-latest.cal \
  http://localhost:8000/probes/P-001/calibrations/latest
cat headers.txt
# HTTP/1.1 200 OK
# Content-Type: text/csv
# Content-Length: 1284
# X-Probe-Id: P-001
# X-Version: 2
# X-Sha256: 9f2c…e1
# X-Integrity: ok
# X-Review-Status: ready
```

只要最新版正文与提交时记录的 SHA-256/大小一致，就原样返回字节（支持 `HEAD`）。

只查状态、不取正文：

```bash
curl -sS http://localhost:8000/probes/P-001/status
curl -sS 'http://localhost:8000/probes/P-001/calibrations/latest?meta=1'
```

### 3) 正文损坏 → 该版待复检（不回退旧版）

当最新版正文被改写、截断、位腐或文件缺失时，下载接口返回：

```http
HTTP/1.1 409 Conflict
X-Review-Status: pending_reinspection
Content-Type: application/json; charset=utf-8
```

```json
{
  "ok": false,
  "error": "latest_version_pending_reinspection",
  "code": "PENDING_REINSPECTION",
  "message": "探头 P-001 的最新已提交校准表 v2 正文校验未通过（corrupt），该版本标记为待复检；即使上一版完好也不会自动回退下发，请重新检定后上传新表恢复。",
  "probe_id": "P-001",
  "version": 2,
  "review_status": "pending_reinspection",
  "integrity": "corrupt",
  "expected_sha256": "…",
  "actual_sha256": "…"
}
```

- `GET /probes/P-001/status` 与 `GET /probes` 同步反映 `distribution_status: "pending_reinspection"`。
- 上一版（如 v1）仍可通过 `/calibrations/1` 读取，但其完好**不会**让 latest 接口回退——这正是「报该版待复检」的语义。
- 其他探头的上传/下载完全不受影响（按探头独立目录与状态）。
- 复检后 `POST` 一张新表得到 v3：v3 校验通过，latest 立即恢复 `ready` 并可下发；v2 的 `pending_reinspection/corrupt` 历史标记在版本清单中保留。

### 4) 回收旧版磁盘占用

```bash
# 默认策略：每个探头只保留最新 1 版，回收其余旧版（同步，返回释放字节）
curl -sS -X POST http://localhost:8000/probes/P-001/reclaim \
  -H 'Content-Type: application/json' -d '{"keep":1}'

# 保留最新 3 版
curl -sS -X POST .../P-001/reclaim -d '{"keep":3}'

# 回收指定版本 / 某版本之前的全部旧版
curl -sS -X POST .../P-001/reclaim -d '{"versions":[1,2]}'
curl -sS -X POST .../P-001/reclaim -d '{"before_version":5}'

# 后台回收（大目录/多版本时使用）：返回 202 + job_id，可轮询
curl -sS -X POST .../P-001/reclaim -d '{"keep":1,"async":true}'
curl -sS http://localhost:8000/jobs/rc-xxxxxxxxxxxxxxxx

# 回收单个旧版；最新版受保护 -> 409 latest_version_protected
curl -sS -X DELETE http://localhost:8000/probes/P-001/calibrations/1
```

回收后正文文件被 unlink 释放磁盘，版本元数据保留为墓碑（`lifecycle: "reclaimed"`），
再下载该版本得到 `410 VERSION_RECLAIMED`；版号永不复用（始终单调递增）。
回收逐个版本进行，**每个目标之间不持锁**，因此回收期间 `POST` 新表照常快速提交。

---

## 持久化与崩溃恢复设计

### 数据布局（`./data`）

```
data/
├── manifest.json                 # 权威状态：探头 -> 版本元数据/校验和/生命周期（原子替换）
├── manifest.json.bak             # 上一份 manifest 兜底备份
├── jobs/
│   └── rc-<16hex>.json           # 回收作业日志（目标、逐目标状态、释放字节）
└── probes/
    └── <探头目录名>/              # 合法探头号直接用原名；含特殊字符时用 p-<sha256前16位>
        ├── bodies/
        │   ├── v000001.cal       # 已提交正文（不可变；文件名=版号）
        │   └── v000002.cal
        └── staging/
            └── upload-<uuid>.part# 上传中的半写文件
```

### 提交协议（上传）

1. 请求体流式写入 `staging/upload-<uuid>.part`，边写边算 SHA-256，写完 `flush + fsync`；
2. 持全局短锁分配单调版号，`os.replace` 把 staging 原子改名为 `bodies/vNNNNNN.cal`，并 fsync 目录；
3. 在内存 manifest 中追加版本条目（含 sha256/size/时间），原子写 `manifest.json.tmp → fsync → replace`，再 fsync 数据目录；
4. 返回版号。客户端只有收到 201 才视为提交成功。

因此：

- 写正文途中崩溃 → 重启时 `staging/*.part` 全部删除（**舍弃未提交半写表**）；
- 改名后、manifest 提交前崩溃 → 留下的 `bodies/` 孤儿文件在恢复时按「无 manifest 引用」清理；
- manifest 永远是完整的上一版或新版（`os.replace` 原子性）。

### 回收状态机（崩溃安全）

每个回收目标按三步持久化推进：

1. 作业日志 `jobs/rc-*.json` 落盘（含完整目标清单）；manifest 条目置 `reclaiming`，
   同时记录**删除前文件长度**（`reclaim_freed_bytes`，开始处理时正文已缺失则记 0）与
   **归属作业**（`reclaim_job`），原子保存——回收意图与释放量依据先持久化；
2. `unlink` 正文并 fsync 目录（ENOENT 视为已删除，幂等）；
3. manifest 条目置 `reclaimed`（墓碑，保留历史复检标记）并保存；作业目标记 `done`、
   累加 `freed_bytes` 并原子更新日志。

释放量归属规则：两个作业选中同一版时，只有实际删除它的作业（`reclaim_job` 指向者）
计入该版释放量，另一作业记 0；强停发生在「删正文后、写作业日志前」时，重启按
manifest 中已落盘的 `reclaim_freed_bytes`/`reclaim_job` 补记到原作业，
再重启也不会漏记或重复计入。

启动恢复 `Store.recover()` 在对外服务前执行：

1. 清理所有 staging 半写文件与 manifest 临时文件；
2. 载入 manifest（损坏则回退 `.bak`）；
3. 把所有停在 `reclaiming` 的条目幂等收尾；
4. 扫描 `jobs/rc-*.json`，对未完成作业逐目标续做，并把作业标记为 `recovered`；
5. 清理无引用的孤儿正文；
6. 重新校验**每个探头最新版**的 SHA-256/大小，重建 `ready / pending_reinspection` 状态并持久化；
7. 打印恢复报告（`GET /healthz` 的 `recovery` 字段可见，例如
   `{"staging_files_removed":1,"reclaim_targets_finished":19,"jobs_recovered":1,"latest_pending":["P-PEND"],"latest_ok":[...]}`）。

所以「回收中强停再启动」后：回收最终一致地完成（或停在可安全续做的状态），
回收前/期间已提交的新表在 manifest 中有完整记录、正文在位，可直接下载；
损坏最新版的待复检状态由校验重新得出并保留。

### 完整性校验时机

- 提交时记录 SHA-256 与大小；
- 启动时校验所有探头最新版；
- 每次下载 latest / 指定版本前再校验一次（磁盘上的事后损坏可被即时发现）；
- 校验结果回写 manifest（`integrity`: `ok|corrupt|missing|reclaimed`，
  `review_status`: `ready|pending_reinspection|reclaimed`）。

---

## 故障演练手册（可直接照做）

```bash
# 0) 起服务并造一张两版的探头表
docker compose up -d --build
curl -sS -X POST localhost:8000/probes/P-TEST/calibrations --data-binary @v1.csv
curl -sS -X POST localhost:8000/probes/P-TEST/calibrations --data-binary @v2.csv

# 1) 模拟最新版正文损坏（改写第 10 字节；宿主直接改绑定挂载里的文件）
printf '\x00' | dd of=data/probes/P-TEST/bodies/v000002.cal bs=1 seek=10 conv=notrunc

# 2) 检测台下载 / 状态查询 -> 待复检
curl -sS -w '\nHTTP %{http_code}\n' localhost:8000/probes/P-TEST/calibrations/latest
curl -sS localhost:8000/probes/P-TEST/status

# 3) 模拟断电强停后重启（SIGKILL），待复检状态必须仍在
docker compose kill
docker compose up -d
curl -sS localhost:8000/probes/P-TEST/status

# 4) 复检后提交新表 -> 恢复下发
curl -sS -X POST localhost:8000/probes/P-TEST/calibrations --data-binary @v3.csv
curl -sS localhost:8000/probes/P-TEST/calibrations/latest -o latest.cal && cmp v3.csv latest.cal

# 5) 回收旧版；在回收窗口内强停，验证恢复
for i in $(seq 1 20); do echo "version $i $(head -c 4000 /dev/zero | tr '\0' 'a')" > v$i.csv; \
  curl -sS -X POST localhost:8000/probes/P-CRASH/calibrations --data-binary @v$i.csv >/dev/null; done
curl -sS -X POST localhost:8000/probes/P-CRASH/reclaim -d '{"keep":1,"async":true,"step_delay_ms":200}'
sleep 1
curl -sS -X POST localhost:8000/probes/P-CRASH/calibrations --data-binary @v21.csv   # 回收中提交新表
docker compose kill
docker compose up -d
curl -sS localhost:8000/probes/P-CRASH/calibrations/latest | cmp - v21.csv          # 新表保留
curl -sS localhost:8000/healthz | python3 -m json.tool                              # 看 recovery 报告
```

---

## 自测

`scripts/selftest.py` 会自动拉起 `app/server.py`（临时 DATA_DIR、随机端口），跑完 90+ 项断言，
覆盖上传四种编码、路径别名、损坏 409/不回退、跨探头隔离、复检恢复、同步/异步回收、
回收中 SIGKILL、重启续做、半写清理、二次重启幂等等全部关键场景：

```bash
python3 scripts/selftest.py
# 结尾输出：[selftest] 结果: 97 passed, 0 failed
```

---

## 配置项（环境变量）

| 变量 | 默认 | 说明 |
|---|---|---|
| `DATA_DIR` | `/data`（本地直跑建议显式指定） | 数据根目录 |
| `HOST` | `0.0.0.0` | 监听地址 |
| `LISTEN_PORTS` | `8000,8080` | 进程内监听端口（逗号分隔） |
| `HEALTH_PORT` | `8000` | `--healthcheck` 探活端口 |
| `MAX_UPLOAD_BYTES` | `134217728`（128 MiB） | 单表上传上限 |

单实例假设：本服务设计为**单副本**运行（Compose 未做横向扩展），全部一致性依赖本地
manifest 原子协议与进程内锁；不要对同一 `./data` 启动多个实例。

## 仓库内容

```
app/server.py          # 全部服务端逻辑（标准库单文件）
scripts/selftest.py    # 端到端自测（含强停/恢复场景）
Dockerfile             # python:3.11-slim，无第三方依赖
docker-compose.yml     # 单服务 + 绑定挂载 ./data + 健康检查 + 双端口
.dockerignore / .gitignore
```
