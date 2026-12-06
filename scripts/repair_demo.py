#!/usr/bin/env python3
"""从 API 试修共享卷上的“半行日志”（仅依赖 Python 标准库）。

完整走查值班修复流程（对真实运行的服务 + 真实卷文件）：

  1. 建演练、向 h1/h2 提交日志、触发断电，让引擎把规范 JSONL 落到共享卷；
  2. 在卷上把 h1.jsonl 末尾改成三种损坏现场，分别调用修复 API：
       A. 末行内容完整但缺换行      -> POST .../logs/repair 只补换行；
       B. 未换行的半行坏尾         -> POST .../logs/repair 原字节隔离并截断，
                                     返回隔离文件位置，重试不产生第二份尾片；
       C. 已带换行的坏记录         -> POST .../logs/repair 返回 409 与字节偏移，
                                     文件原样保留；
  3. 每步都用原查询接口 GET /api/drills/<id>/volume/logs 回读核对。

损坏字节由本脚本直接写入 ``--volume-dir``（本地直跑 uvicorn 时就是
SHARED_VOLUME_DIR；Docker Compose 下命名卷在容器内 /data/shared，
请按 README“Docker Compose 试修半行日志”一节用
``docker compose exec -T api python -`` 注入，再调同一个 API）。

用法（先启动服务，例如）：
    SHARED_VOLUME_DIR=./data/shared \\
      /tmp/repair-venv/bin/uvicorn app.main:app --host 127.0.0.1 --port 8000

    python3 scripts/repair_demo.py
    python3 scripts/repair_demo.py --base http://127.0.0.1:8000 \\
        --volume-dir /workspace/data/shared
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_BASE = os.environ.get("API_BASE", "http://127.0.0.1:8000").rstrip("/")
DEFAULT_VOLUME = os.environ.get("SHARED_VOLUME_DIR", str(REPO_ROOT / "data" / "shared"))

CHECKS: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> bool:
    CHECKS.append((name, bool(ok), detail))
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))
    return bool(ok)


def call(method: str, path: str, body: dict[str, Any] | None = None,
         base: str = DEFAULT_BASE, timeout: float = 15.0) -> tuple[int, Any]:
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json; charset=utf-8"
    req = urllib.request.Request(base + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", "replace")
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, {"raw": raw}


def line(char: str = "=", n: int = 78) -> None:
    print(char * n)


def wait_terminal(base: str, did: str, timeout: float = 20.0) -> dict[str, Any]:
    deadline = time.time() + timeout
    last: dict[str, Any] = {}
    while time.time() < deadline:
        status, drill = call("GET", f"/api/drills/{did}", base=base)
        if status == 200:
            last = drill
            if drill.get("terminal"):
                return drill
        time.sleep(0.1)
    raise RuntimeError(f"演练 {did} 未在 {timeout}s 内终态: {json.dumps(last, ensure_ascii=False)[:500]}")


def h1_path(volume_dir: Path, did: str) -> Path:
    return volume_dir / "drills" / did / "h1.jsonl"


def volume_records(base: str, did: str) -> dict[str, Any]:
    status, vd = call("GET", f"/api/drills/{did}/volume/logs", base=base)
    if status != 200:
        raise RuntimeError(f"卷回读失败 HTTP {status}: {vd}")
    return vd


def host_file(vd: dict[str, Any], host: str) -> dict[str, Any]:
    for f in vd.get("files", []):
        if f["host_id"] == host:
            return f
    raise RuntimeError(f"卷回读中没有 {host} 文件: {json.dumps(vd, ensure_ascii=False)[:500]}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="从 API 试修半行日志的端到端演示")
    parser.add_argument("--base", default=DEFAULT_BASE, help="API 基址（默认 $API_BASE 或 127.0.0.1:8000）")
    parser.add_argument("--volume-dir", default=DEFAULT_VOLUME,
                        help="宿主机上的共享卷目录（默认 $SHARED_VOLUME_DIR 或 ./data/shared）")
    args = parser.parse_args(argv)
    base = args.base.rstrip("/")
    volume_dir = Path(args.volume_dir).expanduser().resolve()

    line()
    print("JSONL 末行修复 API 试修演示")
    print(f"API 地址: {base}")
    print(f"本地卷目录: {volume_dir}")
    line("-")

    status, health = call("GET", "/healthz", base=base)
    if status != 200:
        print(f"[FATAL] API 不可达 HTTP {status}: {health}\n请先启动服务：uvicorn app.main:app --port 8000 或 docker compose up --build")
        return 2
    print(f"健康检查 OK: {health.get('status')} / {health.get('service')} v{health.get('version')}")

    # 1) 造一次真实演练并落盘
    status, drill = call("POST", "/api/drills", {
        "flush_delay_seconds": 0.05,
        "shutdown_ack_delay_seconds": 0.1,
        "storage_ack_delay_seconds": 0.1,
        "ups_remaining_seconds": 8.0,
        "late_ack_delay_seconds": 0.2,
        "hosts": {},
    }, base=base)
    if status != 200:
        print(f"[FATAL] 创建演练失败 HTTP {status}: {drill}")
        return 2
    did = drill["id"]
    print(f"创建演练 {did}")
    for host, message in [
        ("h1", "演示基线日志 h1-1：电费结算批次开始"),
        ("h1", "演示基线日志 h1-2：UPS 负载 62%"),
        ("h2", "演示基线日志 h2-1：对账请求 200 OK"),
    ]:
        status, resp = call("POST", f"/api/drills/{did}/hosts/{host}/logs",
                            {"message": message, "level": "INFO"}, base=base)
        if status != 202:
            print(f"[FATAL] 提交日志失败 {host} HTTP {status}: {resp}")
            return 2
    status, _ = call("POST", f"/api/drills/{did}/power-outage", base=base)
    if status != 200:
        print(f"[FATAL] 触发断电失败 HTTP {status}")
        return 2
    final = wait_terminal(base, did)
    check("真实演练正常终态 succeeded", final["phase"] == "succeeded", f"phase={final['phase']}")

    path = h1_path(volume_dir, did)
    if not path.is_file():
        print(f"[FATAL] 找不到卷文件 {path}；若服务跑在 Docker 中，请按 README 的 "
              "docker compose exec 方式注入损坏，或用 --volume-dir 指向挂载卷。")
        return 2
    vd = volume_records(base, did)
    h1_before = host_file(vd, "h1")
    baseline_count = h1_before["record_count"]
    check("基线 h1.jsonl 已由引擎落盘并可回读", baseline_count == 2,
          f"{path.relative_to(volume_dir)} records={baseline_count} size={h1_before['size_bytes']}B")
    good_bytes = path.read_bytes()

    repair_url = f"/api/drills/{did}/hosts/h1/logs/repair"

    # 2) 情形 A：末行内容完整、只缺换行
    line("-")
    print("情形 A：末行是完整 JSON，仅缺换行（应只补 1 个换行字节）")
    complete_tail = json.dumps(
        {"schema": "shutdown-drill/log-record/v1", "drill_id": did, "host_id": "h1",
         "seq": 3, "level": "INFO", "message": "完整记录-A：内容齐全但末尾没有换行"},
        ensure_ascii=False,
    ).encode("utf-8")
    with path.open("ab") as fh:
        fh.write(complete_tail)
    size_a_before = path.stat().st_size

    status, diag = call("GET", repair_url, base=base)
    check("诊断分类 = complete_line_missing_newline",
          status == 200 and diag.get("classification") == "complete_line_missing_newline",
          f"HTTP {status} classification={diag.get('classification')} "
          f"offset={diag.get('tail', {}).get('byte_offset')}")

    status, res = call("POST", repair_url, base=base)
    check("修复 A 返回 newline_appended 且 bytes_added=1",
          status == 200 and res.get("action") == "newline_appended" and res.get("bytes_added") == 1,
          f"HTTP {status} action={res.get('action')}")
    check("A 后文件字节 = 原字节 + 完整尾行 + 单个换行",
          path.read_bytes() == good_bytes + complete_tail + b"\n"
          and path.stat().st_size == size_a_before + 1)

    vd = volume_records(base, did)
    h1_a = host_file(vd, "h1")
    check("原查询接口读回 3 条且无解析错误",
          h1_a["record_count"] == 3
          and [r.get("message") for r in h1_a["records"]][-1] == "完整记录-A：内容齐全但末尾没有换行"
          and all("_parse_error" not in r for r in h1_a["records"]),
          f"records={h1_a['record_count']}")

    # 3) 情形 B：未换行的半行坏尾 -> 隔离原字节
    line("-")
    print("情形 B：未换行的半行坏尾（应原字节隔离 + 截断，返回隔离位置）")
    bad_tail = '{"seq": 4, "message": "半行残片-B：写到一半进程崩溃'
    tail_bytes = bad_tail.encode("utf-8")
    with path.open("ab") as fh:
        fh.write(tail_bytes)
    snapshot_b = path.read_bytes()

    status, diag = call("GET", repair_url, base=base)
    check("诊断分类 = bad_tail_unterminated",
          status == 200 and diag.get("classification") == "bad_tail_unterminated",
          f"offset={diag.get('tail', {}).get('byte_offset')} length={diag.get('tail', {}).get('byte_length')}")

    status, res = call("POST", repair_url, base=base)
    check("修复 B 返回 tail_quarantined",
          status == 200 and res.get("action") == "tail_quarantined", f"HTTP {status} {res.get('message', '')[:80]}")
    q = res.get("quarantine") or {}
    qpath = volume_dir / q.get("path", "")
    check("隔离文件位置已返回且保存的是原字节",
          bool(q.get("path")) and qpath.is_file() and qpath.read_bytes() == tail_bytes
          and q.get("sha256") == hashlib.sha256(tail_bytes).hexdigest(),
          f"quarantine={q.get('path')} reused={q.get('reused')}")
    check("原文件恰好去掉坏尾、保留此前全部字节并以换行结尾",
          path.read_bytes() == good_bytes + complete_tail + b"\n"
          and path.read_bytes().endswith(b"\n") and tail_bytes not in path.read_bytes(),
          f"before={len(snapshot_b)}B after={path.stat().st_size}B")

    vd = volume_records(base, did)
    h1_b = host_file(vd, "h1")
    check("原查询接口仍读回 A 的 3 条完整记录（坏尾不计入）",
          h1_b["record_count"] == 3 and all("_parse_error" not in r for r in h1_b["records"]),
          f"records={h1_b['record_count']}")

    # 重试同一处损坏（相同尾片再次出现）-> 内容寻址复用，只留一份尾片
    with path.open("ab") as fh:
        fh.write(tail_bytes)
    status, res2 = call("POST", repair_url, base=base)
    qdir = volume_dir / "quarantine" / "drills" / did / "h1"
    fragments = list(qdir.glob("tail-*.bin")) if qdir.is_dir() else []
    check("重试同一损坏复用同一尾片且隔离区只有一份",
          status == 200 and res2.get("quarantine", {}).get("reused") is True
          and res2.get("quarantine", {}).get("path") == q.get("path") and len(fragments) == 1,
          f"fragments={len(fragments)}")
    # 再修一次让原文件回到健康态
    call("POST", repair_url, base=base)

    # 4) 情形 C：已带换行的坏记录 -> 报偏移、文件原样保留
    line("-")
    print("情形 C：已带换行的坏记录（应 409 报字节偏移，文件原样保留）")
    bad_line = '{"seq": 5, "message": "这是一条已经换行的坏记录", "broken": ' + "\n"
    bad_line_bytes = bad_line.encode("utf-8")
    with path.open("ab") as fh:
        fh.write(bad_line_bytes)
    snapshot_c = path.read_bytes()
    bad_offset = len(snapshot_c) - len(bad_line_bytes)

    status, diag = call("GET", repair_url, base=base)
    check("诊断 C 报出 bad_record_with_newline 与偏移",
          status == 200 and diag.get("classification") == "bad_record_with_newline"
          and (diag.get("bad_record") or {}).get("byte_offset") == bad_offset,
          f"offset={(diag.get('bad_record') or {}).get('byte_offset')} line={(diag.get('bad_record') or {}).get('line_number')}")

    status, err = call("POST", repair_url, base=base)
    e = err.get("error", {})
    check("修复 C 返回 409 BAD_RECORD_WITH_NEWLINE 且 details 带偏移",
          status == 409 and e.get("code") == "BAD_RECORD_WITH_NEWLINE"
          and (e.get("details") or {}).get("byte_offset") == bad_offset,
          f"HTTP {status} code={e.get('code')} offset={(e.get('details') or {}).get('byte_offset')}")
    check("C 后原文件字节原样保留", path.read_bytes() == snapshot_c)

    vd = volume_records(base, did)
    h1_c = host_file(vd, "h1")
    parse_errors = [r for r in h1_c["records"] if r.get("_parse_error")]
    check("原查询接口把坏行标为 _parse_error（行号一致）",
          len(parse_errors) == 1 and parse_errors[0].get("line") == (
              (diag.get("bad_record") or {}).get("line_number")),
          f"parse_errors={parse_errors}")

    # 5) 汇总
    line("=")
    passed = sum(1 for _, ok, _ in CHECKS if ok)
    total = len(CHECKS)
    print(f"演示核对 {passed}/{total} 项通过")
    print(f"演练号: {did}")
    print(f"最终 h1 文件（含按规程保留的已换行坏行，需人工处理）: {path}")
    print(f"隔离尾片目录: {volume_dir / 'quarantine' / 'drills' / did / 'h1'}")
    print("可继续用以下命令查看卷与隔离区：")
    print(f"  curl -sS {base}/api/drills/{did}/volume/logs | python3 -m json.tool")
    print(f"  find {volume_dir / 'quarantine'} -type f")
    line("=")
    return 0 if passed == total else 1


if __name__ == "__main__":
    sys.exit(main())
