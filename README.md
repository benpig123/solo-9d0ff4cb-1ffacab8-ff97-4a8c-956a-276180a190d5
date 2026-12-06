# UPS 停电停机演练（FastAPI + Docker Compose）

机房停电应急演练系统：值班员趁 UPS 还有电，按规程停掉**两台日志主机（h1/h2）**和**共用存储（storage）**。
本项目用 FastAPI 把整套流程做成可通过 API 试跑、可自动自测的演练环境，日志真实写入一个共享卷目录（Compose 命名卷）。

除原有停机演练外，本次新增**共享卷 JSONL 末行修复能力**：共享卷上某主机日志断在最后一行时，
值班员可按**演练号 + 主机**调用修复 API——末行内容完整只补换行；未换行的坏尾原字节另存隔离区并返回位置；
已换行的坏记录报字节偏移且文件原样保留。修复与引擎落盘用同路径锁串行，坏尾未清前新日志不会粘到残片上；
服务重启后仍可修复卷上旧文件，并从原日志查询接口读回完整记录。

- 技术栈：FastAPI + Pydantic v2 + asyncio 状态机 + 原生 JS 看板；无外部服务依赖、无数据库。
- 交付形态：`docker compose up --build` 一键启动；也可本地 uvicorn 直跑。
- 自测：`pytest` **19 个用例全绿**（原 7 个演练用例 + 新增 12 个修复用例）；
  `scripts/api_drill.py all` 对真实 HTTP 服务跑通 3 个场景全部 PASS；
  `scripts/repair_demo.py` 对真实 uvicorn 跑通三种损坏现场 **16/16 项核对 PASS**，并实测了重启后修复旧卷文件。

---

## 1. 业务规则与实现映射

| 需求（题目） | 实现位置 | 行为 |
| --- | --- | --- |
| 向两台主机提交日志 | `POST /api/drills/{id}/hosts/{h1\|h2}/logs` | 仅 `ready`（断电前）受理，返回 202 与记录序号 |
| 设置落盘延迟、关机回执延迟、主机失联、UPS 剩余供电时间 | `POST /api/drills` / `PUT .../config` 的 `DrillConfigIn` | 全局参数 + `hosts.h1/h2` 单机覆盖；单位秒、支持小数 |
| 断电后主机拒收新日志 | `engine.DrillManager.submit_log` + 路由 | 阶段非 `ready` 一律 `409 LOG_REJECTED_POWER_LOST`（终态后重复断电/改参同样 409） |
| 各自等已受理日志写入共享卷再关机 | `engine._host_sequence` | 断电后每台主机先按受理顺序逐条 `sleep(flush_delay)` → 追加 JSONL + `fsync`；全部落盘后才发关机指令 |
| 一台失联，另一台照常收尾 | `HostState.unreachable` 分支 | 失联主机窗口内无回执；另一台协程独立并行，正常落盘、回执、`confirmed` |
| 两台主机都确认后才能下发存储停机指令 | `_orchestrate` + `all_hosts_confirmed_event` 闸门 | 编排器等待双确认事件后才调用 `_command_storage`；失联场景下该事件永不置位，存储指令永不发出 |
| 供电耗尽时存储仍未确认 → 失败并列出未确认设备 | `_ups_watchdog` → `_finalize_failure` | UPS 时限到点终判 `failed`，`unconfirmed_devices` 列出所有未确认设备（含状态与原因） |
| 此后不再下发停机指令；迟到回执不改判 | `Drill.terminal` 守卫 + `_ingest_*_ack` | 终判后所有回执进入 `late_receipts` 与 `late_ack_ignored` 事件，不回改阶段/设备状态/结论 |
| 可查共享卷上实际落盘的日志 | `GET /api/drills/{id}/volume/logs`、`GET /api/volume/files` | 直接从磁盘 JSONL 回读（非内存），另可用 `docker compose exec` 查看卷文件；**不依赖内存演练状态，服务重启后旧演练照样回读** |
| 共享卷 JSONL 断在最后一行，保住完整日志、残片单独留存 | `GET/POST /api/drills/{id}/hosts/{h1\|h2}/logs/repair`（短别名 `.../hosts/{h1\|h2}/repair`） | 字节级扫描分四类处置：完整缺换行只补 1 个换行；未换行坏尾原字节写入 `quarantine/` 内容寻址文件并截断原文件；已换行坏记录返回 409 与字节偏移、文件原样保留；详见下文 **5.1 节** |
| 修复与落盘交错不粘接、不丢已写记录 | `app/repair.py` + `VolumeStore` 同路径 `threading.Lock` + 追加末字节闸门 | 扫描-判定-改写全程持锁，与 `append_record` 互斥；文件末尾不是换行时追加直接抛 `CorruptTailError`，新记录绝不接在坏尾上；不同主机不同锁，h2 照常落盘 |
| 隔离失败原文件不动、重试只留一份尾片 | `LogRepairer._quarantine_tail`（先原子写隔离+fsync/rename，后截断原文件） | 隔离写失败抛 `QUARANTINE_WRITE_FAILED` 且原文件一字节不动；隔离文件名含尾片 SHA-256，重试复用同一文件（`reused:true`）；截断失败后重试同样复用 |
| Docker Compose 启动、从 API 试跑 | `Dockerfile`、`docker-compose.yml`、`scripts/api_drill.py`、`scripts/repair_demo.py`、看板 `/` | 命名卷 `shared-logs → /data/shared`；内置 3 个一键场景 + 1 个半行修复演示 |

### 状态机

```
            POST /drills(配置)        POST .../power-outage
  (无) ───────────────────────▶ ready ───────────────────────▶ outage
                                  │                                │
                                  │ 提交日志(202)                  ├─ 双主机+存储在 UPS 时限内确认 ─▶ succeeded
                                  │ 改参数(PUT)                    │
                                  │                                └─ UPS 看门狗到点 ────────────▶ failed
                                  ▼
                          断电后提交日志 → 409
```

`outage` 内部并行跑两条主机收尾协程；编排器在**双主机确认**后启动存储协程；一个 UPS 看门狗协程在 `ups_remaining_seconds` 后无条件终判失败。
所有后台协程都在同一 asyncio 事件循环内，状态迁移在同步段完成，不存在竞态；终判标志是唯一裁决点。

### 时序模型（便于设置参数）

- 每条已受理日志的落盘耗时 = `flush_delay_seconds`（单机可用 `hosts.<id>.flush_delay_seconds` 覆盖），同主机日志按序串行写。
- 主机从下发关机指令到确认 = `ack_delay_seconds`（失联主机在窗口内不回执）。
- 存储从指令到确认 = `storage_ack_delay_seconds`。
- UPS 倒计时从**触发断电时刻**开始，预算 = `ups_remaining_seconds`；API 实时返回 `ups.remaining_seconds`。
- 失联主机在终判后 `late_ack_delay_seconds` 会产生一条模拟迟到回执，用于端到端验证“不改判”；慢到越过时限的可达主机回执也会被同一守卫登记为迟到。

---

## 2. 目录结构

```
/workspace
├── app/
│   ├── main.py        # FastAPI 工厂、路由（含末行修复 GET/POST 与短别名）、CORS、场景预设、看板入口
│   ├── schemas.py     # Pydantic 配置/日志模型与参数校验
│   ├── engine.py      # 演练状态机、asyncio 编排、UPS 看门狗、迟到回执守卫、ApiError(details)
│   ├── volume.py      # 共享卷 JSONL 追加(fsync)/磁盘回读/文件清单、按文件锁、坏尾追加闸门
│   └── repair.py      # JSONL 字节级扫描分类 + LogRepairer（补换行/坏尾隔离/偏移报告/幂等）
├── static/
│   └── index.html     # 零依赖单页演练看板（参数表单、主机卡片、时间线、卷内容、末行修复面板）
├── scripts/
│   ├── api_drill.py       # 纯标准库 API 试跑驱动（normal/lost-contact/storage-timeout/all）
│   ├── repair_demo.py     # 纯标准库半行日志修复演示（三种损坏现场 + 16 项断言，可接 CI）
│   └── run_api_drill.sh   # 包装脚本
├── tests/
│   ├── conftest.py    # 每测试独立 tmp 共享卷 + ASGI client
│   ├── test_drill.py  # 7 个演练用例（正常/失联超时/存储超时/拒收/校验/场景/看板）
│   └── test_repair.py # 12 个修复用例（扫描边界、四类分类、隔离/落盘失败注入、重启、并发交错、引擎交错）
├── Dockerfile
├── docker-compose.yml
├── .dockerignore
├── requirements.txt          # 运行依赖
├── requirements-dev.txt      # 测试依赖
├── pytest.ini
└── README.md
```

---

## 3. 用 Docker Compose 启动（推荐交付路径）

```bash
cd /workspace
docker compose up --build
```

启动后：

- 演练看板：<http://localhost:8000/>（可在页面上设参数、提交日志、触发断电、看时间线与卷落盘）
- Swagger 文档：<http://localhost:8000/docs>
- 健康检查：`curl http://localhost:8000/healthz`

Compose 会创建命名卷 `ups-shutdown-drill_shared-logs` 并挂载到容器 `/data/shared`，
引擎把日志写到 `/data/shared/drills/<drill_id>/h1.jsonl` 与 `h2.jsonl`。

从宿主机核对共享卷真实文件：

```bash
# 经容器查看
docker compose exec api ls -R /data/shared
docker compose exec api sh -c 'cat /data/shared/drills/<drill_id>/h1.jsonl'

# 或用临时容器直接挂同一个命名卷
docker run --rm -v ups-shutdown-drill_shared-logs:/v alpine ls -R /v
```

一键 API 试跑（在宿主机，需 Python 3，仅用标准库）：

```bash
python3 scripts/api_drill.py all
# 也可单独跑：normal | lost-contact | storage-timeout
python3 scripts/api_drill.py lost-contact --base http://localhost:8000
```

### 3.1 从 API 试修半行日志（Docker Compose，端到端用法）

```bash
cd /workspace
docker compose up --build            # 启动 api（命名卷 ups-shutdown-drill_shared-logs → /data/shared）
B=http://localhost:8000

# 1) 造一次演练并让两台主机把规范 JSONL 落到共享卷（也可直接用看板/场景）
DID=$(curl -sS -X POST $B/api/drills -H 'Content-Type: application/json' -d '{}' | jq -r .id)
curl -sS -X POST $B/api/drills/$DID/hosts/h1/logs -H 'Content-Type: application/json' \
  -d '{"message":"修复演示基线 h1-1","level":"INFO"}' >/dev/null
curl -sS -X POST $B/api/drills/$DID/hosts/h1/logs -H 'Content-Type: application/json' \
  -d '{"message":"修复演示基线 h1-2","level":"INFO"}' >/dev/null
curl -sS -X POST $B/api/drills/$DID/power-outage >/dev/null
sleep 2                              # 短延迟配置下日志已逐条 fsync 落盘并终态

# 2) 在共享卷里把 h1.jsonl 末尾弄成“未换行的半行坏尾”（模拟崩溃断尾）
docker compose exec -T api python - "$DID" <<'PY'
import sys
from pathlib import Path
did = sys.argv[1]
p = Path(f"/data/shared/drills/{did}/h1.jsonl")
# 故意写一段不闭合的 JSON、且不加结尾换行；按原字节追加
fragment = '{"seq": 99, "message": "半行日志：写到一半进程/掉电'
with p.open("ab") as f:
    f.write(fragment.encode("utf-8"))
print("corrupted", p, p.stat().st_size, "bytes")
PY

# 3) 先只读诊断：返回分类、坏尾字节偏移/长度（不改文件）
curl -sS $B/api/drills/$DID/hosts/h1/logs/repair | jq .

# 4) 调用修复 API：坏尾原字节隔离到 /data/shared/quarantine/...，原文件截断到最后一个好换行
curl -sS -X POST $B/api/drills/$DID/hosts/h1/logs/repair | jq .
#    响应里 quarantine.path 即隔离文件在卷内的位置，例如
#    quarantine/drills/<DID>/h1/tail-<sha256>.bin

# 5) 用“原日志查询接口”读回完整记录（基线 2 条都在，坏尾不计入）
curl -sS $B/api/drills/$DID/volume/logs | jq '.files[] | {host_id, record_count, records:[.records[].message]}'

# 6) 核对卷上原文件与隔离尾片（容器内或旁路 alpine 挂同一命名卷均可）
docker compose exec api sh -c 'ls -l /data/shared/drills/'$DID' /data/shared/quarantine/drills/'$DID'/h1'
docker compose exec api sh -c 'tail -c 200 /data/shared/drills/'$DID'/h1.jsonl | xxd | tail -5'

# 7) 服务重启后旧文件仍可修：docker compose restart api，再重复第 3~5 步即可
#    （演练内存状态会丢，GET /api/drills/<DID> 返回 404 属预期；卷文件与修复/回读不受影响）
```

想一次看完**三种损坏现场**（完整缺换行只补换行 / 未换行坏尾隔离 / 已换行坏记录报偏移），并带
PASS/FAIL 断言与退出码，本地直跑服务后执行纯标准库演示脚本：

```bash
# 终端 A：本地直跑（默认卷目录 /workspace/data/shared；Docker 场景请按上面的 exec 注入）
SHARED_VOLUME_DIR=./data/shared python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000
# 终端 B：
python3 scripts/repair_demo.py                       # 默认 --base 127.0.0.1:8000 --volume-dir ./data/shared
python3 scripts/repair_demo.py --base http://localhost:8000 \
  --volume-dir /path/to/shared/volume                # 卷在宿主机可见时显式指定
```

停止：`docker compose down`（加 `-v` 会删除共享卷）。

---

## 4. 本地无 Docker 直跑（开发/自测方式）

```bash
cd /workspace
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt          # 自测再装：pip install -r requirements-dev.txt

SHARED_VOLUME_DIR=./data/shared \
  uvicorn app.main:app --host 0.0.0.0 --port 8000
```

另开终端：

```bash
python3 scripts/api_drill.py all
python3 -m pytest tests/ -v
```

> 本仓库的实测是在一个**没有 Docker 守护进程、系统 Python 无 pip/ensurepip** 的沙箱中完成的：
> 用 `python3 -m venv /tmp/repair-venv`（缺 pip）+ get-pip.py 引导，再 `pip install -r requirements.txt -r requirements-dev.txt`，
> 以与 Dockerfile `CMD` 等价的 `/tmp/repair-venv/bin/python -m uvicorn app.main:app --host 127.0.0.1 --port 8000` 实跑
> （修复演示脚本另用系统 `python3` 跑过，证明客户端仅需标准库）。
> Compose/YAML 与构建上下文已做静态校验；`docker compose up --build` 本身需在有 Docker 的环境执行（见“余项”）。

---

## 5. API 手册（摘要）

基址 `http://localhost:8000`，所有请求/响应均为 JSON；错误体统一为
`{"error": {"code": "...", "message": "..."}}`。

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/healthz` | 健康检查 |
| POST | `/api/drills` | 创建演练，body 为完整配置（可空 `{}` 用默认值） |
| GET | `/api/drills` | 演练列表摘要 |
| GET | `/api/drills/{id}` | 完整状态：阶段、UPS 剩余、两台主机/存储状态、全部事件、未确认设备、迟到回执 |
| PUT | `/api/drills/{id}/config` | 断电前修改参数（断电后 409 `CONFIG_LOCKED`） |
| POST | `/api/drills/{id}/hosts/{h1\|h2}/logs` | 提交日志 `{"message":"...","level":"INFO"}`，仅 ready 受理 |
| POST | `/api/drills/{id}/power-outage` | 触发断电并启动编排（重复触发 409） |
| GET | `/api/drills/{id}/volume/logs` | **从共享卷磁盘回读**该演练的 JSONL 日志（重启后仍可用，含 `drill_dir_exists`） |
| GET | `/api/volume/files` | 共享卷全部文件清单（路径/大小/mtime，含 `quarantine/` 隔离尾片） |
| GET | `/api/drills/{id}/hosts/{h1\|h2}/logs/repair` | **只读诊断**末行损坏分类、字节偏移、推荐动作（不改文件） |
| POST | `/api/drills/{id}/hosts/{h1\|h2}/logs/repair` | **按演练号+主机修复末行**（补换行 / 隔离坏尾 / 409 报坏行偏移）；短别名 `/api/drills/{id}/hosts/{h1\|h2}/repair` 等价 |
| GET | `/api/scenarios` | 内置场景与预设参数 |
| POST | `/api/scenarios/{normal\|lost-contact\|storage-timeout}/run` | 一键创建+提交+断电，返回初始状态 |

### curl 走查示例（失联超时）

```bash
B=http://localhost:8000
DID=$(curl -sS -X POST $B/api/drills -H 'Content-Type: application/json' -d '{
  "flush_delay_seconds": 0.25,
  "shutdown_ack_delay_seconds": 0.6,
  "storage_ack_delay_seconds": 0.6,
  "ups_remaining_seconds": 4.0,
  "late_ack_delay_seconds": 1.0,
  "hosts": {"h2": {"unreachable": true}}
}' | jq -r .id)

curl -sS -X POST $B/api/drills/$DID/hosts/h1/logs -H 'Content-Type: application/json' \
  -d '{"message":"h1 收尾日志","level":"INFO"}'
curl -sS -X POST $B/api/drills/$DID/hosts/h2/logs -H 'Content-Type: application/json' \
  -d '{"message":"h2 失联前受理日志","level":"WARN"}'

curl -sS -X POST $B/api/drills/$DID/power-outage
watch -n 0.3 "curl -sS $B/api/drills/$DID | jq -c '{phase, ups:.ups.remaining_seconds, unconfirmed:[.unconfirmed_devices[].device_id], late:[.late_receipts[].device_id]}'"

curl -sS $B/api/drills/$DID/volume/logs | jq .
```

预期：约 4s 后 `phase=failed`、`unconfirmed=["h2","storage"]`、`storage.phase=idle`（指令未下发）；
约 5s 出现 1 条 h2 迟到回执，`phase` 仍为 `failed`。

### 5.1 JSONL 末行修复（按演练号 + 主机，本次新增）

目标文件固定为 `<SHARED_VOLUME_DIR>/drills/<drill_id>/<host_id>.jsonl`（`host_id` 仅 `h1`/`h2`）。
修复逻辑在 `app/repair.py`，按**字节偏移**扫描（不依赖行号猜测、不重写完好字节），分四种状态处置：

| 扫描分类 `classification` | 磁盘现场 | API 处置 | HTTP / `action` | 文件变化 |
| --- | --- | --- | --- | --- |
| `empty` / `healthy` | 空文件，或所有已换行记录均为合法 JSON 对象 | 不处理，幂等返回 | 200 / `none`，`changed=false` | 无 |
| `complete_line_missing_newline` | 最后一个 `\n` 之后的末段是完整 JSON，仅缺结尾换行 | **只追加 1 个 `\n`**（`bytes_added=1`） | 200 / `newline_appended` | 仅末尾 +1 字节，其余字节不动 |
| `bad_tail_unterminated` | 末段无法解析且无换行（半行残片/坏尾） | 先把残片**原字节**原子写入隔离区并 fsync，再把原文件 `truncate(tail_offset)` | 200 / `tail_quarantined`，返回 `quarantine.path` | 原文件截到最后一个好换行；好记录全保留 |
| `bad_record_with_newline` | 存在**已带换行**的坏 JSON 行 | 报出该行 `line_number` 与 `byte_offset`（响应 `error.details`），**拒绝自动修复** | **409** `BAD_RECORD_WITH_NEWLINE` | 文件原样保留，不创建隔离区，转人工核对 |

辅助接口 `GET .../logs/repair` 只诊断不写：返回 `classification`、`tail.{byte_offset,byte_length,preview}`、
`bad_record.{line_number,byte_offset,newline_offset,raw_preview}`、`recommended_actions`。
目标文件不存在返回 404 `LOG_FILE_NOT_FOUND`；未知主机 404 `UNKNOWN_HOST`；非法演练号 400 `INVALID_DRILL_ID`。

**隔离区布局与幂等**

```
<SHARED_VOLUME_DIR>/quarantine/drills/<drill_id>/<host_id>/tail-<sha256(尾片原字节)>.bin
```

- 隔离文件内容就是坏尾的**原始字节**（不转码、不补换行、不做 JSON 修复）；文件名含 SHA-256，
  同一处损坏重试路径不变：文件已存在且字节一致时直接复用，响应 `quarantine.reused=true`，
  因此“重试同一处损坏只留一份尾片”。
- 写入采用 `临时文件 → fsync → os.replace → fsync 目录`；**隔离写失败时根本不会打开原文件改写**，
  返回 500 `QUARANTINE_WRITE_FAILED`，原文件字节不变。若隔离成功后截断原文件失败，返回
  500 `REPAIR_WRITE_FAILED`（`details.stage="truncate_tail"` 且带已保存的隔离位置），重试即复用尾片完成截断。
- 隔离区在共享卷根下，`GET /api/volume/files` 与 `docker compose exec api ls -R /data/shared` 都能看到。

**并发交错与重启语义**

- `VolumeStore` 为每个文件维护一把按绝对路径登记的 `threading.Lock`；`append_record`（引擎经
  `asyncio.to_thread` 调用）与 `LogRepairer.repair/diagnose`（API 经 `asyncio.to_thread` 调用）
  对**同一文件**的“检查-写入/扫描-处置”全程互斥。
- 追加落盘新增末字节闸门：文件非空且最后一个字节不是 `\n` 时抛 `CorruptTailError`，拒绝追加。
  因此坏尾未清除前，引擎/任何写入都不可能把新记录粘到残片后面；修复完成（补换行或截断到好换行）后追加自动恢复。
- 锁是** per-file** 的：修 `h1.jsonl` 不影响 `h2.jsonl`，另一台主机的落盘协程照常写自己的文件。
- 修复与卷回读只依赖磁盘路径与 `drill_id/host_id`；`GET /api/drills/{id}/volume/logs` 也改为
  纯磁盘视图（新增 `drill_dir_exists`），不再要求演练在内存中。**服务/容器重启后**内存演练状态丢失
  （`GET /api/drills/{id}` 仍 404，这是既有单进程内存设计），但旧 JSONL 与隔离区都在卷上，
  修复 API 可直接修旧文件，原查询接口立即可读回完整记录。
- 看板 `/` 的“📦 共享卷实际落盘日志”卡片新增末行修复条（选 h1/h2 → 诊断/修复）与每个文件的
  “诊断/修复末行”按钮，结果区展示分类、偏移与隔离位置；2s 轮询只刷新卷内容，不覆盖修复结果。

修复响应示例（坏尾隔离，字段经精简）：

```json
{
  "drill_id": "drill-f97752c07575",
  "host_id": "h1",
  "path": "drills/drill-f97752c07575/h1.jsonl",
  "changed": true,
  "action": "tail_quarantined",
  "classification_before": "bad_tail_unterminated",
  "classification_after": "healthy",
  "tail_offset": 746,
  "tail_bytes_quarantined": 64,
  "readable_records_after": 3,
  "ends_with_newline_after": true,
  "quarantine": {
    "path": "quarantine/drills/drill-f97752c07575/h1/tail-eaf3991b….bin",
    "bytes": 64,
    "sha256": "eaf3991bda727ce76461cb0a3cb7f5b40102a2102581e6605fc3b9a426507c1a",
    "reused": false
  }
}
```

已换行坏记录的错误体（HTTP 409，文件不动）：

```json
{"error": {"code": "BAD_RECORD_WITH_NEWLINE",
  "message": "drills/<id>/h1.jsonl 第 4 行是已带换行的坏 JSON 记录（字节偏移 746）；……文件原样保留……",
  "details": {"path": "drills/<id>/h1.jsonl", "line_number": 4, "byte_offset": 746,
              "newline_offset": 818, "preserved": true}}}
```

---

## 6. 自测与实测结果（本次交付前实际执行）

### 6.1 自动化测试：`pytest tests/ -v`

本次交付前在引导出的 `/tmp/repair-venv`（Python 3.11 + fastapi/pytest/httpx/pyyaml）中连续执行：

```
19 passed in 8.85s
```

且连续 3 轮 `pytest tests/ -q` 均为 **19 passed**（含 0.5s 级真实交错时序与 24 线程并发用例，无 flake）。

原 7 个演练用例（`tests/test_drill.py`，全部保持通过）：

| 用例 | 覆盖的规则 |
| --- | --- |
| `test_normal_shutdown_success_and_volume_persistence` | 正常停机全链路成功；事件顺序满足“双确认→存储指令→成功”；3 条日志在卷上 JSONL 真实存在且顺序一致；磁盘文件断言 |
| `test_lost_contact_timeout_lists_h2_and_storage_and_late_ack_ignored` | h2 失联、h1 照常确认；存储指令事件不存在且 `storage=idle`；失败清单恰为 `{h2,storage}`；卷上两台日志都在；终判后 h2 迟到回执被登记且不改判；终态后断电/日志均 409 |
| `test_storage_timeout_only_storage_unconfirmed` | 双主机确认、存储指令已发但回执慢于 UPS；失败清单仅 `{storage}`；存储迟到回执不改判 |
| `test_logs_rejected_immediately_after_outage` | 断电瞬间提交即 409 `LOG_REJECTED_POWER_LOST` |
| `test_config_validation_and_unknown_host` | UPS≤0 / 未知主机覆盖 → 422；未知演练/主机 → 404；断电后改参 → 409 |
| `test_scenario_endpoints_and_health` | `/healthz`、场景列表、`/api/scenarios/normal/run` 一键成功、未知场景 404 |
| `test_dashboard_served` | `/` 返回看板 HTML（含新增修复面板） |

新增 12 个修复用例（`tests/test_repair.py`）：

| 用例 | 覆盖的规则 |
| --- | --- |
| `test_scan_bytes_classification_edge_cases` | 纯函数边界：空文件/仅空行健康；对象与标量完整尾行均判“只补换行”；CRLF 尾行兼容；坏尾/坏行偏移与物理行号；第一条坏行优先 |
| `test_complete_line_missing_newline_only_appends_newline` | 完整 JSON 缺换行 → `newline_appended`、`bytes_added=1`；字节断言“原字节+尾行+`\n`”；查询接口读回 2 条无 `_parse_error`；重复修复 `none` 幂等 |
| `test_bad_unterminated_tail_quarantines_original_bytes_and_dedups` | 坏尾分类/偏移正确；隔离文件字节与尾片**完全一致**、sha256 正确；原文件恰好截到好换行；查询读回 2 条好记录；清单含隔离文件；相同尾片再现时 `reused=true` 且隔离目录始终 1 份 |
| `test_newline_terminated_bad_record_reports_offset_and_keeps_file` | 已换行坏行 → 409 `BAD_RECORD_WITH_NEWLINE` + `details.byte_offset/line_number`；文件 sha/字节不变；未创建隔离区；查询接口 `_parse_error.line` 一致 |
| `test_quarantine_write_failure_leaves_original_untouched` | 把 `quarantine` 根路径占成普通文件模拟**隔离写失败** → 500 `QUARANTINE_WRITE_FAILED`；原文件字节快照不变；排除故障后修复成功 |
| `test_truncate_failure_then_retry_reuses_single_fragment` | 覆写 `_truncate_to` 注入**截断落盘失败** → 500 `REPAIR_WRITE_FAILED`；尾片已落盘 1 份、原文件仍含坏尾；正常 repairer 重试 `reused=true` 并截断成功，仍只 1 份 |
| `test_newline_append_failure_leaves_file_unchanged` | 覆写 `_append_newline` 注入**补换行写失败** → 500 `REPAIR_WRITE_FAILED`；文件保持无换行原状 |
| `test_repair_old_files_after_restart_and_readback_through_original_api` | 真实短演练产出旧文件后，用**全新 `DrillManager`+`create_app` 指向同一卷**模拟重启：演练详情 404；原卷查询接口 200 读回 3 条；h1 坏尾隔离、h2 缺换行补 newline；再查读回全部完整记录；隔离片在卷上 |
| `test_bad_tail_gate_blocks_append_and_other_host_persists` | 坏尾未清时 `append_record` 抛 `CorruptTailError` 且文件不粘接不变；h2 追加照常成功；修复后 h1 新记录独立成行、顺序正确 |
| `test_repair_racing_concurrent_appends_never_glues_lines` | 1 个修复线程 + 24 个追加线程并发：无异常；最终每行均为合法 JSON；坏尾不在原文件、隔离区恰好 1 份原字节；记账“被挡+成功=24”，基线记录保留 |
| `test_engine_flush_interleaves_with_api_repair_and_keeps_all_records` | 真实引擎（h1 两条日志、flush 0.5s）断电后 t+0.08s 调修复 API，在首条落盘窗口内清掉预注入坏尾；演练 `succeeded`、无 `host_sequence_error`；卷上 h1 = 注入的 G0 + 引擎两条且顺序正确；h2 照常落盘确认 |
| `test_repair_route_validation_and_openapi` | 未知主机 404、缺文件 404 `LOG_FILE_NOT_FOUND`、非法演练号 400 `INVALID_DRILL_ID`；短别名路由可用；OpenAPI 同时注册两个修复路径的 GET/POST |

测试使用 `httpx.ASGITransport` 直接驱动 FastAPI，每个用例注入 `tmp_path` 下的独立 `VolumeStore`，
后台 asyncio 协程在同一事件循环真实运行（亚秒级时序），不是 mock 时序；失败注入通过“文件系统障碍”
与 `LogRepairer` 可覆写写盘原语实现，覆盖题目要求的“修复时落盘失败与隔离失败”两类故障。

### 6.2 对真实 uvicorn 服务的 API 试跑：`python3 scripts/api_drill.py all`

三个场景全部 `✅ PASS`（脚本对终态、未确认设备集合、各设备阶段、409 拒收、卷记录数、迟到回执逐项断言）。实测关键时间线：

**normal（配置 flush 0.3s/条、主机回执 0.7s、存储回执 0.7s、UPS 12s，每主机 2 条日志）**

```
t+0.00  power_outage（UPS 剩余 12s）
t+0.25/0.51/0.61  4 条日志逐条 log_persisted → drills/drill-c2b94a0af209/{h1,h2}.jsonl
t+0.61  两台主机下发关机指令
t+1.31  h1、h2 host_confirmed
t+1.31  storage_shutdown_command（闸门满足）
t+2.01  storage_confirmed → drill_succeeded（判胜时 UPS 尚余 9.99s）
断电后补提日志 → HTTP 409 LOG_REJECTED_POWER_LOST
共享卷回读 records=4/4，文件大小与内容正确
```

**lost-contact（h2 unreachable，UPS 4s，late 1.0s）**

```
t+0.51  h1/h2 各自 2 条日志全部落盘；h2 下发指令后 host_unreachable
t+1.10  h1 host_confirmed（另一台照常收尾）
t+4.00  drill_failed：2 台未确认 = 日志主机 h2、共享存储；storage.phase=idle（指令从未下发）
HTTP 409 拒收验证通过
t+5.00  late_ack_ignored：h2 模拟迟到回执登记，verdict_at_receipt=failed，结论不变
共享卷 records=4/4（含失联主机 h2 的日志）
```

**storage-timeout（主机快速，storage ack 2.5s，UPS 1.0s）**

```
t+0.23  h1/h2 confirmed → storage_shutdown_command（storage=commanded）
t+1.00  drill_failed：1 台未确认 = 共享存储
t+2.73  storage 迟到回执被登记，phase 仍 failed
```

### 6.3 原生 curl + jq 走查

对在 127.0.0.1:8000 运行的服务执行了完整 curl 流程（创建 `drill-c7c2d81381ed`、各提交 1 条、断电、jq 轮询）：
终态 `succeeded`，h1/h2/storage 均 `confirmed`；终态后提交返回
`HTTP 409 {"error":{"code":"LOG_REJECTED_POWER_LOST",...}}`；
磁盘上 `/tmp/shutdown-drill-shared/drills/drill-c7c2d81381ed/h1.jsonl`、`h2.jsonl` 各 258 字节，
API 卷回读 `record_count=2`。服务日志全程无 Traceback / 5xx。

### 6.4 修复功能的真实服务实测（uvicorn 实跑，非 mock）

用与 Dockerfile `CMD` 等价的 `/tmp/repair-venv/bin/python -m uvicorn app.main:app --host 127.0.0.1 --port 8000`
（Python 3.11.2 + 实际安装的 fastapi/pydantic v2）做了三轮真实 HTTP 验证：

1. **修复演示脚本** `python3 scripts/repair_demo.py`（系统 `python3`，仅标准库；服务默认卷 `/workspace/data/shared`）：
   建演练 `drill-3e98ca5910a1` → 引擎真实落盘 2 条 h1 基线 → 依次注入 A/B/C 三种损坏现场，
   **16/16 项核对全部 PASS、退出码 0**。关键实测值：
   - A：完整尾行 186 B 无换行，诊断 `complete_line_missing_newline offset=560`，修复 `newline_appended bytes_added=1`，
     磁盘字节断言 `原560B + 尾行 + \n`，卷回读 3 条；
   - B：坏尾 64 B（`offset=746`），修复返回隔离路径
     `quarantine/drills/drill-3e98ca5910a1/h1/tail-eaf3991b….bin`，隔离文件 sha256 与尾片一致、字节逐字相同；
     原文件 810 B → 746 B（恰好截掉坏尾）；相同尾片重试 `reused=true`，隔离目录始终 1 份；
   - C：已换行坏行（第 4 行，`byte_offset=746`）→ `HTTP 409 BAD_RECORD_WITH_NEWLINE`，
     `details.byte_offset=746`，修复前后 `sha256sum` 一致；卷回读 `_parse_error.line=4`。
   - 同一脚本此前还对 `--volume-dir /tmp/repair-demo-shared` 的实例跑过一遍，同样 16/16。
2. **原三场景回归**：对同一服务执行 `python3 scripts/api_drill.py all` 与 `bash scripts/run_api_drill.sh`，
   normal/lost-contact/storage-timeout 全部 `✅ PASS`（退出码 0）；uvicorn 日志 118+ 个请求无 Traceback、无 5xx
   （预期的 409 正常记录）。
3. **重启实测**：`kill`  uvicorn 后用**同一卷目录**重启服务：
   - `GET /api/drills/drill-f97752c07575` → 404 `DRILL_NOT_FOUND`（内存状态已清空，符合单进程设计）；
   - `GET .../volume/logs` → 200，旧文件 h1=4 行（3 好 + 1 个既有坏行）、h2=1 条，`drill_dir_exists=true`；
   - 向 h2 注入 66 B 未换行半行（`offset=280`）→ 经**短别名** `POST .../hosts/h2/repair` 返回
     `tail_quarantined`，隔离 `tail-46bb2457….bin`（66 B），卷回读 h2 只剩 1 条完整记录；
   - 对 h1 上演示遗留的已换行坏行再调修复 → 仍 409 且偏移 746/行 4，`sha256sum` 前后一致；
   - `GET /api/volume/files` 列出 h1/h2 两份隔离尾片。
4. **看板**：内联 JS 通过 `node --check` 语法校验；`GET /` 200 且页面含修复条与 `repairLog` 逻辑。

### 6.5 交付前核对

- `/tmp/repair-venv/bin/python -m pytest tests/ -v` → **19 passed**（原 7 + 新增 12），连跑 3 轮稳定。
- `scripts/repair_demo.py` → **16/16 PASS**（含隔离失败/幂等等路径的等价自动化覆盖在 pytest 中）；
  `scripts/api_drill.py all` 与 `scripts/run_api_drill.sh` → **3/3 PASS**。
- `docker-compose.yml` 通过 PyYAML 解析，服务/端口/命名卷/健康检查结构正确；
  Dockerfile 的 `COPY requirements.txt / app / static` 源路径均存在，新增 `app/repair.py` 随 `app/` 进入镜像；
  应用 OpenAPI 注册全部业务路径（含两个修复路径的 GET/POST 与 `/healthz`、看板 `/`）。
- `git status`：本次新增 `app/repair.py`、`tests/test_repair.py`、`scripts/repair_demo.py`，
  修改 `app/main.py`、`app/volume.py`、`app/engine.py`、`static/index.html`、`README.md`；
  运行产物 `data/`（含演示卷）、`__pycache__/`、`.pytest_cache/` 均被 `.gitignore` 排除。
- 沙箱内 `docker` CLI/守护进程仍不可用（见第 8 节余项），Compose 未在此环境实跑；
  已用等价 uvicorn 进程完成全部功能与故障注入实测。

---

## 7. 实现内容小结

1. **可运行的 FastAPI 服务**：演练 9 组路由 + 末行修复 2 组路径（各含 GET 诊断/POST 修复，另有短别名）
   + 统一错误码（`ApiError.details` 可携带字节偏移/隔离位置）+ OpenAPI + 健康检查 + CORS；
   模块级 `app` 供 uvicorn/Compose 使用，`create_app(manager=...)` 供测试注入。
2. **确定性的演练引擎**：`Drill/HostState/StorageState/Event/LogRecord` 数据模型 + asyncio 编排协程 + UPS 看门狗 + 终判守卫，事件流带墙钟与相对断电秒数。
3. **真实共享卷**：`VolumeStore` 把日志以 JSONL 追加到真实目录并 `fsync`，查询接口从磁盘回读；
   Compose 用命名卷挂载 `/data/shared`；新增 per-file 锁与坏尾追加闸门。
4. **JSONL 末行修复子系统（本次新增）**：`app/repair.py` 字节级扫描四分类；补换行（1 字节）、
   坏尾原字节内容寻址隔离（原子写+fsync+幂等复用）、已换行坏记录报偏移且不动文件；
   隔离失败原文件不动、截断失败重试只留一份尾片；与引擎落盘锁串行，交错场景下好记录保留、新日志不接坏尾、另一主机不受影响；重启后可修旧文件并经原查询接口读回。
5. **两种失败路径 + 成功路径**：正常成功、失联超时（列 h2+storage、闸门不开）、存储超时（仅 storage），并统一实现“迟到回执不改判”。
6. **零依赖看板**：参数表单、两主机日志提交、一键三场景、UPS 倒计时条、设备状态徽章、失败设备清单、迟到回执区、增量事件时间线、卷 JSONL 预览、**末行修复面板（诊断/修复/逐文件按钮）**，600ms/2s 轮询。
7. **可重复自测资产**：19 个 pytest 用例（ASGI 全链路 + 磁盘字节断言 + 故障注入 + 并发/交错 + 扫描边界）、
   纯标准库 API 试跑脚本与半行修复演示脚本（均带 PASS/FAIL 断言与退出码，可接 CI）。
8. **容器化交付**：单镜像 `python:3.11-slim`、非 root 用户、healthcheck、Compose 命名卷与端口映射；修复功能无需新增依赖。

---

## 8. 余项与已知限制

- **本沙箱无 Docker 守护进程，也没有 `docker` CLI / root 装 Docker**，因此未在此环境实际执行
  `docker compose up --build` 与 `docker compose exec` 注入；README 3.1 的 Docker 走查命令已按
  Compose 服务名、`-T` 传 stdin、容器内 `/data/shared` 路径逐条核对，但需在有 Docker 的机器上复验。
  本次全部后端行为用与容器 `CMD` 等价的 uvicorn 进程 + ASGI/pytest 实测；Compose/YAML/Dockerfile 已静态校验。
  如基础镜像拉取或 PyPI 网络受限，需配置镜像源（构建期 `pip install` 访问 PyPI）。
- 演练状态保存在**单进程内存**（设计为单副本、单 uvicorn worker）；容器/进程重启后演练状态与事件丢失
  （`GET /api/drills/<id>` 404），但**共享卷上的 JSONL 与 `quarantine/` 尾片保留**，且卷查询/修复接口
  已改为纯磁盘工作，重启后可直接修复旧文件。若要多副本或历史回溯，可把 `DrillManager` 接到 SQLite/Redis，并让 worker 无状态化。
- 修复策略对“已带换行的坏记录”采取**只报偏移、不自动改写**的保守策略（避免误删已成行证据）；
  值班员需人工核对该字节区间后，可手动从卷上处理或基于隔离/备份恢复。当前只自动处置“末行”问题
  （题目范围）；文件中部的坏行仅由查询接口以 `_parse_error` 暴露。
- 隔离文件为内容寻址（SHA-256）且不自动清理；长期运行后 `quarantine/` 会累积不同尾片，
  可按需加保留期/清理脚本；同一尾片字节只占一份。
- 时间采用真实 `asyncio.sleep` 秒级延迟（支持小数，自测用 0.02–0.5s 时序），未做虚拟时钟/单步 tick；
  超大日志量下按“同主机顺序写”建模，可按需改为并发/批量落盘。
- “主机失联”按演练语义建模为：供电窗口内无关机回执；为验证题目明确要求的“迟到回执不改判”，
  引擎会在终判后按 `late_ack_delay_seconds` 注入一条迟到回执（存储慢回执则由真实睡眠到期自然产生）。
- 接口无鉴权/多租户，定位为内网演练与教学环境；看板为原生 HTML/JS，无前端构建链；修复接口会直接改写卷文件，
  生产化时建议加鉴权、审计日志与操作确认（本次响应/事件外未额外落修复审计台账，隔离 sidecar 元数据目前在 API 响应中）。
- 未做压测与长时间运行稳定性测试；后台协程在应用关闭时统一 cancel 并 gather；
  并发测试覆盖单文件多线程竞争，但未在多进程/多副本挂载同一卷的场景下验证（命名卷 + 单容器是本交付部署形态）。
