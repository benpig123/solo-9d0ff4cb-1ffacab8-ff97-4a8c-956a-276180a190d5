"""JSONL 末行修复自测。

覆盖题目要求的全部关键规则：
- 末行缺换行但内容完整 -> 只补换行（恰好 1 字节）；
- 未换行坏尾 -> 原字节隔离、返回隔离位置、原文件截断、重试只留一份尾片；
- 已换行坏记录 -> 报字节偏移与行号、409、文件原样保留；
- 隔离写失败 -> 原文件不动；截断失败重试 -> 复用同一尾片；补换行写失败 -> 文件不变；
- 服务重启（全新 manager/app 指向同一卷）-> 仍可修旧文件，原查询接口读回完整记录；
- 修复与落盘交错：坏尾未清时追加被闸门拒绝且不粘接，已写好记录保留，
  另一台主机照常落盘；多线程并发修复/追加不产生粘接行；
- 真实演练引擎在第一条日志落盘前的窗口内完成修复，后续落盘全部成功。
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import threading

import pytest
from httpx import ASGITransport, AsyncClient

from app.engine import ApiError, DrillManager
from app.main import create_app
from app.repair import LogRepairer
from app.volume import CorruptTailError, VolumeStore


def host_path(volume: VolumeStore, drill_id: str, host_id: str):
    return volume.root / "drills" / drill_id / f"{host_id}.jsonl"


def append_good(volume: VolumeStore, drill_id: str, host_id: str, seq: int, message: str) -> bytes:
    """用生产落盘层写一条规范记录，返回写入后文件的全部字节。"""
    volume.append_record(
        drill_id,
        host_id,
        {
            "schema": "shutdown-drill/log-record/v1",
            "drill_id": drill_id,
            "host_id": host_id,
            "seq": seq,
            "level": "INFO",
            "message": message,
        },
    )
    return host_path(volume, drill_id, host_id).read_bytes()


def raw_tail(text: str) -> bytes:
    return text.encode("utf-8")


async def _wait_terminal(client: AsyncClient, drill_id: str, timeout: float = 10.0) -> dict:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    last = None
    while loop.time() < deadline:
        r = await client.get(f"/api/drills/{drill_id}")
        assert r.status_code == 200
        last = r.json()
        if last["terminal"]:
            return last
        await asyncio.sleep(0.02)
    raise AssertionError(f"演练 {drill_id} 超时未终态: {json.dumps(last, ensure_ascii=False)[:800]}")


REPAIR_PATH = "/api/drills/{did}/hosts/{host}/logs/repair"


def rp(did: str, host: str = "h1") -> str:
    return REPAIR_PATH.format(did=did, host=host)


# ---------------------------------------------------------------- 分类与修复


async def test_complete_line_missing_newline_only_appends_newline(env):
    """情形一：末行 JSON 完整但缺换行 -> 只补一个 \\n，其余字节不变。"""
    client = env["client"]
    volume = env["volume"]
    did = "drill-repair-newline"

    good_bytes = append_good(volume, did, "h1", 1, "完好记录一")
    complete_tail = json.dumps(
        {"schema": "shutdown-drill/log-record/v1", "seq": 2, "message": "内容完整仅缺换行"},
        ensure_ascii=False,
    ).encode("utf-8")
    path = host_path(volume, did, "h1")
    with path.open("ab") as fh:
        fh.write(complete_tail)
    size_before = path.stat().st_size

    r = await client.get(rp(did))
    assert r.status_code == 200, r.text
    diag = r.json()
    assert diag["classification"] == "complete_line_missing_newline"
    assert diag["ends_with_newline"] is False
    assert diag["tail"]["byte_offset"] == len(good_bytes)
    assert diag["tail"]["byte_length"] == len(complete_tail)
    assert diag["recommended_actions"] == ["append_newline"]

    r = await client.post(rp(did))
    assert r.status_code == 200, r.text
    res = r.json()
    assert res["changed"] is True
    assert res["action"] == "newline_appended"
    assert res["bytes_added"] == 1
    assert res["classification_before"] == "complete_line_missing_newline"
    assert res["classification_after"] == "healthy"
    assert res["ends_with_newline_after"] is True

    # 字节级断言：恰好在原文件末尾多了一个换行
    assert path.read_bytes() == good_bytes + complete_tail + b"\n"
    assert path.stat().st_size == size_before + 1

    # 原日志查询接口读回两条完整记录，无解析错误
    r = await client.get(f"/api/drills/{did}/volume/logs")
    assert r.status_code == 200
    vd = r.json()
    assert vd["drill_dir_exists"] is True
    h1 = next(f for f in vd["files"] if f["host_id"] == "h1")
    assert h1["record_count"] == 2
    assert [rec["message"] for rec in h1["records"]] == ["完好记录一", "内容完整仅缺换行"]
    assert all("_parse_error" not in rec for rec in h1["records"])

    # 重复修复幂等：healthy，不再改动
    r = await client.post(rp(did))
    assert r.status_code == 200
    again = r.json()
    assert again["action"] == "none" and again["changed"] is False
    assert path.read_bytes() == good_bytes + complete_tail + b"\n"


async def test_bad_unterminated_tail_quarantines_original_bytes_and_dedups(env):
    """情形二：未换行坏尾 -> 原字节隔离、返回位置、原文件截断、重试只留一份。"""
    client = env["client"]
    volume = env["volume"]
    did = "drill-repair-quarantine"

    good_bytes_1 = append_good(volume, did, "h1", 1, "好记录 A")
    good_bytes_2 = append_good(volume, did, "h1", 2, "好记录 B")
    assert good_bytes_2.startswith(good_bytes_1)
    good_bytes = good_bytes_2
    path = host_path(volume, did, "h1")

    tail = raw_tail('{"seq": 3, "message": "半行残片-在引号处截断", "broken":')
    with pytest.raises(json.JSONDecodeError):
        json.loads(tail)
    with path.open("ab") as fh:
        fh.write(tail)
    assert path.read_bytes() == good_bytes + tail

    r = await client.get(rp(did))
    assert r.status_code == 200, r.text
    diag = r.json()
    assert diag["classification"] == "bad_tail_unterminated"
    assert diag["tail"]["byte_offset"] == len(good_bytes)
    assert diag["tail"]["byte_length"] == len(tail)
    assert "quarantine_tail_bytes" in diag["recommended_actions"]

    r = await client.post(rp(did))
    assert r.status_code == 200, r.text
    res = r.json()
    assert res["action"] == "tail_quarantined"
    assert res["changed"] is True
    assert res["tail_offset"] == len(good_bytes)
    assert res["tail_bytes_quarantined"] == len(tail)
    q = res["quarantine"]
    assert q is not None and q["reused"] is False
    assert q["bytes"] == len(tail)
    assert q["sha256"] == hashlib.sha256(tail).hexdigest()
    assert q["path"].startswith("quarantine/drills/{did}/h1/".format(did=did))

    # 隔离文件保存的是原字节，一字节不差
    qpath = volume.root / q["path"]
    assert qpath.is_file()
    assert qpath.read_bytes() == tail

    # 原文件恰好截到最后一个好换行，完整记录字节全部保留
    assert path.read_bytes() == good_bytes
    assert path.read_bytes().endswith(b"\n")
    assert tail not in path.read_bytes()

    # 原查询接口读回两条完整记录
    vd = (await client.get(f"/api/drills/{did}/volume/logs")).json()
    h1 = next(f for f in vd["files"] if f["host_id"] == "h1")
    assert h1["record_count"] == 2
    assert [rec["message"] for rec in h1["records"]] == ["好记录 A", "好记录 B"]
    assert all("_parse_error" not in rec for rec in h1["records"])

    # 卷文件清单能看到隔离尾片
    files = (await client.get("/api/volume/files")).json()["files"]
    assert any(f["path"] == q["path"] and f["size_bytes"] == len(tail) for f in files)

    qdir = volume.root / "quarantine" / "drills" / did / "h1"
    assert len(list(qdir.glob("tail-*.bin"))) == 1

    # 再次修复已是健康文件
    r = await client.post(rp(did))
    assert r.status_code == 200 and r.json()["action"] == "none"

    # 同一处损坏（相同尾片字节）再次出现并修复：内容寻址复用同一份尾片
    with path.open("ab") as fh:
        fh.write(tail)
    r = await client.post(rp(did))
    assert r.status_code == 200, r.text
    res2 = r.json()
    assert res2["action"] == "tail_quarantined"
    assert res2["quarantine"]["path"] == q["path"]
    assert res2["quarantine"]["reused"] is True
    assert path.read_bytes() == good_bytes
    assert len(list(qdir.glob("tail-*.bin"))) == 1


async def test_newline_terminated_bad_record_reports_offset_and_keeps_file(env):
    """情形三：已换行的坏记录 -> 409 + 字节偏移/行号，文件原样保留。"""
    client = env["client"]
    volume = env["volume"]
    did = "drill-repair-badline"
    path = host_path(volume, did, "h1")

    good1 = append_good(volume, did, "h1", 1, "坏行之前的好记录")
    bad_line = b'{this is not valid json, broken}\n'
    good2 = json.dumps({"seq": 3, "message": "坏行之后的好记录"}, ensure_ascii=False).encode() + b"\n"
    with path.open("ab") as fh:
        fh.write(bad_line + good2)
    snapshot = path.read_bytes()
    bad_offset = len(good1)

    r = await client.get(rp(did))
    assert r.status_code == 200
    diag = r.json()
    assert diag["classification"] == "bad_record_with_newline"
    assert diag["bad_record"]["byte_offset"] == bad_offset
    assert diag["bad_record"]["line_number"] == 2
    assert diag["bad_record"]["newline_offset"] == bad_offset + len(bad_line) - 1

    r = await client.post(rp(did))
    assert r.status_code == 409
    err = r.json()["error"]
    assert err["code"] == "BAD_RECORD_WITH_NEWLINE"
    assert err["details"]["byte_offset"] == bad_offset
    assert err["details"]["line_number"] == 2
    assert err["details"]["preserved"] is True
    assert "偏移" in err["message"]

    # 文件字节原样保留，且没有创建隔离区
    assert path.read_bytes() == snapshot
    assert not (volume.root / "quarantine").exists()

    # 原查询接口仍把坏行作为 _parse_error 暴露，行号一致
    vd = (await client.get(f"/api/drills/{did}/volume/logs")).json()
    h1 = next(f for f in vd["files"] if f["host_id"] == "h1")
    parse_errors = [rec for rec in h1["records"] if rec.get("_parse_error")]
    assert len(parse_errors) == 1
    assert parse_errors[0]["line"] == 2


# ---------------------------------------------------------------- 失败注入


async def test_quarantine_write_failure_leaves_original_untouched(env):
    """隔离写失败（隔离区路径被普通文件占据）-> 500，原文件一字节不动；解除后修复成功。"""
    client = env["client"]
    volume = env["volume"]
    did = "drill-repair-qfail"
    path = host_path(volume, did, "h1")
    good = append_good(volume, did, "h1", 1, "隔离失败时必须保住的好记录")
    tail = b'{"message": "quarantine write will fail",'
    with path.open("ab") as fh:
        fh.write(tail)
    snapshot = path.read_bytes()

    # 把 quarantine 根路径变成普通文件：隔离目录无法创建/写入
    qroot = volume.root / "quarantine"
    qroot.write_text("blocker: not a directory", encoding="utf-8")

    r = await client.post(rp(did))
    assert r.status_code == 500, r.text
    err = r.json()["error"]
    assert err["code"] == "QUARANTINE_WRITE_FAILED"
    assert err["details"]["stage"] == "quarantine_write"
    assert err["details"]["tail_offset"] == len(good)
    # 原文件不动（坏尾仍在，好记录仍在）
    assert path.read_bytes() == snapshot == good + tail

    # 排除故障后重试：修复成功，尾片落隔离区
    qroot.unlink()
    r = await client.post(rp(did))
    assert r.status_code == 200, r.text
    res = r.json()
    assert res["action"] == "tail_quarantined"
    assert path.read_bytes() == good
    assert (volume.root / res["quarantine"]["path"]).read_bytes() == tail


async def test_truncate_failure_then_retry_reuses_single_fragment(env):
    """隔离成功但截断原文件失败：重试复用同一尾片，隔离区始终只有一份。"""
    volume = env["volume"]
    did = "drill-repair-partial"
    path = host_path(volume, did, "h1")
    good = append_good(volume, did, "h1", 1, "截断失败时保留的好记录")
    tail = b'{"broken-tail-after-quarantine": true,'
    with path.open("ab") as fh:
        fh.write(tail)
    qdir = volume.root / "quarantine" / "drills" / did / "h1"

    class FlakyTruncateRepairer(LogRepairer):
        def __init__(self, store):
            super().__init__(store)
            self.truncate_calls = 0

        def _truncate_to(self, target, offset):  # noqa: D401
            self.truncate_calls += 1
            raise OSError("simulated ENOSPC during truncate")

    flaky = FlakyTruncateRepairer(volume)
    with pytest.raises(ApiError) as excinfo:
        flaky.repair(did, "h1")
    err = excinfo.value
    assert err.status == 500 and err.code == "REPAIR_WRITE_FAILED"
    assert err.details["stage"] == "truncate_tail"
    assert err.details["quarantine"]["bytes"] == len(tail)

    # 隔离尾片已 durable；原文件仍含坏尾（未截断）
    bins = list(qdir.glob("tail-*.bin"))
    assert len(bins) == 1
    assert bins[0].read_bytes() == tail
    assert path.read_bytes() == good + tail

    # 用正常 repairer 重试同一处损坏 -> 复用尾片、截断成功、仍只有一份
    res = LogRepairer(volume).repair(did, "h1")
    assert res["action"] == "tail_quarantined"
    assert res["quarantine"]["reused"] is True
    assert path.read_bytes() == good
    assert len(list(qdir.glob("tail-*.bin"))) == 1
    assert list(qdir.glob("tail-*.bin"))[0].read_bytes() == tail


async def test_newline_append_failure_leaves_file_unchanged(env):
    """情形一的补换行写盘失败 -> 500，文件保持无换行原状。"""
    volume = env["volume"]
    did = "drill-repair-newline-fail"
    path = host_path(volume, did, "h1")
    complete = json.dumps({"seq": 1, "message": "完整但补换行失败"}).encode("utf-8")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(complete)

    class FlakyNewlineRepairer(LogRepairer):
        def _append_newline(self, target):
            raise OSError("simulated failure while appending newline")

    with pytest.raises(ApiError) as excinfo:
        FlakyNewlineRepairer(volume).repair(did, "h1")
    assert excinfo.value.code == "REPAIR_WRITE_FAILED"
    assert excinfo.value.details["stage"] == "append_newline"
    assert path.read_bytes() == complete


# ---------------------------------------------------------------- 重启安全


async def test_repair_old_files_after_restart_and_readback_through_original_api(env):
    """服务重启（内存演练状态清空）后：旧卷文件可修，原查询接口读回完整记录。"""
    client = env["client"]
    volume = env["volume"]

    config = {
        "flush_delay_seconds": 0.02,
        "shutdown_ack_delay_seconds": 0.05,
        "storage_ack_delay_seconds": 0.05,
        "ups_remaining_seconds": 5.0,
        "late_ack_delay_seconds": 0.2,
        "hosts": {},
    }
    r = await client.post("/api/drills", json=config)
    assert r.status_code == 200, r.text
    did = r.json()["id"]
    for host, msg in [
        ("h1", "重启前 h1 记录 1"),
        ("h1", "重启前 h1 记录 2"),
        ("h2", "重启前 h2 记录 1"),
    ]:
        r = await client.post(f"/api/drills/{did}/hosts/{host}/logs", json={"message": msg})
        assert r.status_code == 202, r.text
    r = await client.post(f"/api/drills/{did}/power-outage")
    assert r.status_code == 200
    drill = await _wait_terminal(client, did, timeout=8)
    assert drill["phase"] == "succeeded"

    # —— 模拟进程重启：全新 Manager + App，挂载同一个卷目录 ——
    manager2 = DrillManager(volume)
    app2 = create_app(manager=manager2)
    transport2 = ASGITransport(app=app2)
    async with AsyncClient(transport=transport2, base_url="http://restart-test") as c2:
        # 内存中的演练状态确实没了
        r = await c2.get(f"/api/drills/{did}")
        assert r.status_code == 404
        assert r.json()["error"]["code"] == "DRILL_NOT_FOUND"

        # 原日志查询接口不依赖内存状态，直接从卷读回 3 条完整记录
        r = await c2.get(f"/api/drills/{did}/volume/logs")
        assert r.status_code == 200, r.text
        vd = r.json()
        assert vd["drill_dir_exists"] is True
        assert vd["record_count"] == 3

        # h1：未换行坏尾（隔离修复）；h2：完整内容缺换行（补换行修复）
        p1 = host_path(volume, did, "h1")
        bad_tail = raw_tail('{"seq": 9, "message": "重启后值班员发现的半行", "level":')
        with p1.open("ab") as fh:
            fh.write(bad_tail)
        p2 = host_path(volume, did, "h2")
        h2_complete_tail = json.dumps(
            {"schema": "shutdown-drill/log-record/v1", "drill_id": did, "host_id": "h2",
             "seq": 2, "message": "h2 完整记录仅缺换行"},
            ensure_ascii=False,
        ).encode("utf-8")
        with p2.open("ab") as fh:
            fh.write(h2_complete_tail)

        r = await c2.post(f"/api/drills/{did}/hosts/h1/logs/repair")
        assert r.status_code == 200, r.text
        assert r.json()["action"] == "tail_quarantined"
        r = await c2.post(f"/api/drills/{did}/hosts/h2/logs/repair")
        assert r.status_code == 200, r.text
        assert r.json()["action"] == "newline_appended"

        # 修复后从原查询接口读回全部完整记录
        vd = (await c2.get(f"/api/drills/{did}/volume/logs")).json()
        by_host = {f["host_id"]: f for f in vd["files"]}
        assert by_host["h1"]["record_count"] == 2
        assert [rec["message"] for rec in by_host["h1"]["records"]] == [
            "重启前 h1 记录 1",
            "重启前 h1 记录 2",
        ]
        assert by_host["h2"]["record_count"] == 2
        assert [rec["message"] for rec in by_host["h2"]["records"]] == [
            "重启前 h2 记录 1",
            "h2 完整记录仅缺换行",
        ]
        assert all("_parse_error" not in rec for f in vd["files"] for rec in f["records"])

        q_paths = [
            f["path"]
            for f in (await c2.get("/api/volume/files")).json()["files"]
            if f["path"].startswith("quarantine/")
        ]
        assert len(q_paths) == 1
        assert (volume.root / q_paths[0]).read_bytes() == bad_tail

    await manager2.aclose()


# ---------------------------------------------------------------- 交错/并发


async def test_bad_tail_gate_blocks_append_and_other_host_persists(env):
    """坏尾未清除时：h1 追加被闸门拒绝且不粘接；h2 另一台主机照常落盘；修复后可追加。"""
    volume = env["volume"]
    did = "drill-repair-gate"
    p1 = host_path(volume, did, "h1")
    p2 = host_path(volume, did, "h2")

    good_h1 = append_good(volume, did, "h1", 1, "h1 已成功落盘的记录")
    tail = raw_tail('{"seq": 2, "message": "断在末尾的残片"')
    with p1.open("ab") as fh:
        fh.write(tail)

    # 新日志绝不能接在坏尾上：闸门直接拒绝，文件字节不变
    with pytest.raises(CorruptTailError):
        volume.append_record(did, "h1", {"seq": 99, "message": "试图粘到坏尾后"})
    assert p1.read_bytes() == good_h1 + tail

    # 另一台主机的文件互不影响，照常落盘
    append_good(volume, did, "h2", 1, "h2 不受 h1 坏尾影响照常落盘")
    assert p2.read_bytes().endswith(b"\n")
    assert json.loads(p2.read_bytes().strip())["message"] == "h2 不受 h1 坏尾影响照常落盘"

    # 修复 h1（隔离坏尾）
    res = LogRepairer(volume).repair(did, "h1")
    assert res["action"] == "tail_quarantined"
    assert p1.read_bytes() == good_h1

    # 修复后新记录正常追加，独立成行、顺序正确
    volume.append_record(did, "h1", {"seq": 2, "message": "修复之后的新记录"})
    lines = p1.read_bytes().splitlines()
    assert len(lines) == 2
    parsed = [json.loads(line) for line in lines]
    assert [rec["message"] for rec in parsed] == ["h1 已成功落盘的记录", "修复之后的新记录"]


async def test_repair_racing_concurrent_appends_never_glues_lines(env):
    """多线程下修复与追加交错：任何时刻都不允许残片与新记录粘成一行。"""
    volume = env["volume"]
    did = "drill-repair-race"
    p = host_path(volume, did, "h1")
    p.parent.mkdir(parents=True, exist_ok=True)
    append_good(volume, did, "h1", 0, "基线完好记录")
    tail = raw_tail('{"broken-half": "残片半行未闭合')
    with p.open("ab") as fh:
        fh.write(tail)

    repairer = LogRepairer(volume)
    errors: list[BaseException] = []
    blocked = {"count": 0}
    blocked_lock = threading.Lock()

    def do_repair() -> None:
        try:
            repairer.repair(did, "h1")
        except BaseException as exc:  # noqa: BLE001 - 测试线程收集所有异常
            errors.append(exc)

    def do_append(index: int) -> None:
        try:
            volume.append_record(did, "h1", {"seq": 1000 + index, "message": f"并发新记录 {index}"})
        except CorruptTailError:
            with blocked_lock:
                blocked["count"] += 1
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    repair_thread = threading.Thread(target=do_repair, name="repair")
    append_threads = [threading.Thread(target=do_append, args=(i,), name=f"append-{i}") for i in range(24)]
    repair_thread.start()
    for t in append_threads:
        t.start()
    repair_thread.join(timeout=30)
    for t in append_threads:
        t.join(timeout=30)
    assert not repair_thread.is_alive()
    assert all(not t.is_alive() for t in append_threads)
    assert errors == [], errors

    data = p.read_bytes()
    assert data.endswith(b"\n")
    # 最终每一行都是独立合法 JSON —— 没有任何粘接行
    for line in data.splitlines():
        json.loads(line)
    # 原文件中坏尾字节已不存在；隔离区恰好一份尾片且字节一致
    assert tail not in data
    qdir = volume.root / "quarantine" / "drills" / did / "h1"
    fragments = list(qdir.glob("tail-*.bin"))
    assert len(fragments) == 1
    assert fragments[0].read_bytes() == tail

    # 记账：被闸门挡住的 + 成功写入的 == 24 个并发追加；基线记录保留
    records = VolumeStore._read_jsonl(p)
    assert all("_parse_error" not in rec for rec in records)
    assert len(records) == 1 + (24 - blocked["count"])
    seqs = {rec["seq"] for rec in records}
    assert 0 in seqs
    assert len(seqs) == len(records)


async def test_engine_flush_interleaves_with_api_repair_and_keeps_all_records(env):
    """端到端交错：断电后第一条日志尚在落盘延迟窗口时调用修复 API，
    修复先于追加完成 -> 注入的旧好记录保留、引擎两条记录正常落盘、演练成功；
    h2 不受影响照常落盘确认。"""
    client = env["client"]
    volume = env["volume"]
    did = "drill-repair-engine-race"
    config = {
        "flush_delay_seconds": 0.5,
        "shutdown_ack_delay_seconds": 0.1,
        "storage_ack_delay_seconds": 0.1,
        "ups_remaining_seconds": 8.0,
        "late_ack_delay_seconds": 0.2,
        "hosts": {},
    }
    r = await client.post("/api/drills", json=config)
    assert r.status_code == 200, r.text
    did = r.json()["id"]
    r = await client.post(f"/api/drills/{did}/hosts/h1/logs", json={"message": "引擎 h1 新日志 1"})
    assert r.status_code == 202
    r = await client.post(f"/api/drills/{did}/hosts/h1/logs", json={"message": "引擎 h1 新日志 2", "level": "WARN"})
    assert r.status_code == 202
    r = await client.post(f"/api/drills/{did}/hosts/h2/logs", json={"message": "引擎 h2 照常日志"})
    assert r.status_code == 202

    # 卷上预先存在“一条已成功记录 + 未换行坏尾”（模拟上次崩溃现场）
    p1 = host_path(volume, did, "h1")
    p1.parent.mkdir(parents=True, exist_ok=True)
    pre_good = json.dumps(
        {
            "schema": "shutdown-drill/log-record/v1",
            "drill_id": did,
            "host_id": "h1",
            "seq": 0,
            "level": "INFO",
            "message": "修复前已落盘的完整记录-G0",
        },
        ensure_ascii=False,
        sort_keys=True,
    ).encode("utf-8") + b"\n"
    bad_tail = raw_tail('{"seq": 99, "message": "崩溃留下的半行", "level":')
    p1.write_bytes(pre_good + bad_tail)

    # 触发断电；h1 第一条日志在 0.5s 后才追加
    r = await client.post(f"/api/drills/{did}/power-outage")
    assert r.status_code == 200, r.text
    await asyncio.sleep(0.08)  # 主机协程已进入 draining，尚在第一条 flush 睡眠中

    # 与落盘交错发起修复（同路径锁保证顺序）
    r = await client.post(rp(did))
    assert r.status_code == 200, r.text
    repair_res = r.json()
    assert repair_res["action"] == "tail_quarantined"
    assert (volume.root / repair_res["quarantine"]["path"]).read_bytes() == bad_tail

    drill = await _wait_terminal(client, did, timeout=10)
    assert drill["phase"] == "succeeded", json.dumps(drill["events"], ensure_ascii=False, indent=2)[:1500]
    # 修复后追加全部成功：没有落盘异常事件
    assert not [e for e in drill["events"] if e["type"] == "host_sequence_error"]
    assert drill["hosts"]["h1"]["persisted_log_count"] == 2
    assert drill["hosts"]["h2"]["persisted_log_count"] == 1
    assert drill["hosts"]["h1"]["phase"] == "confirmed"
    assert drill["hosts"]["h2"]["phase"] == "confirmed"

    vd = (await client.get(f"/api/drills/{did}/volume/logs")).json()
    by_host = {f["host_id"]: f for f in vd["files"]}
    assert [rec["message"] for rec in by_host["h1"]["records"]] == [
        "修复前已落盘的完整记录-G0",
        "引擎 h1 新日志 1",
        "引擎 h1 新日志 2",
    ]
    assert all("_parse_error" not in rec for rec in by_host["h1"]["records"])
    assert [rec["message"] for rec in by_host["h2"]["records"]] == ["引擎 h2 照常日志"]


# ---------------------------------------------------------------- 路由校验


async def test_repair_route_validation_and_openapi(env):
    client = env["client"]

    # 未知主机 -> 404 UNKNOWN_HOST
    r = await client.post("/api/drills/drill-whatever/hosts/h9/logs/repair")
    assert r.status_code == 404
    assert r.json()["error"]["code"] == "UNKNOWN_HOST"

    # 主机合法但卷上文件不存在 -> 404 LOG_FILE_NOT_FOUND（GET 诊断同样）
    r = await client.get("/api/drills/drill-never-existed/hosts/h1/logs/repair")
    assert r.status_code == 404
    assert r.json()["error"]["code"] == "LOG_FILE_NOT_FOUND"
    r = await client.post("/api/drills/drill-never-existed/hosts/h1/logs/repair")
    assert r.status_code == 404
    assert r.json()["error"]["code"] == "LOG_FILE_NOT_FOUND"

    # 非法演练号组件（含点号，不在安全字符集）-> 400 INVALID_DRILL_ID
    r = await client.post("/api/drills/drill.bad/hosts/h1/logs/repair")
    assert r.status_code == 400
    assert r.json()["error"]["code"] == "INVALID_DRILL_ID"

    # 短路径别名同样可用
    did = "drill-repair-alias"
    volume = env["volume"]
    append_good(volume, did, "h1", 1, "别名路由修复")
    path = host_path(volume, did, "h1")
    with path.open("ab") as fh:
        fh.write(json.dumps({"message": "缺换行的完整尾行"}, ensure_ascii=False).encode())
    r = await client.post(f"/api/drills/{did}/hosts/h1/repair")
    assert r.status_code == 200, r.text
    assert r.json()["action"] == "newline_appended"
    r = await client.get(f"/api/drills/{did}/hosts/h1/repair")
    assert r.status_code == 200 and r.json()["classification"] == "healthy"

    # OpenAPI 注册了修复路径的 GET/POST
    spec = (await client.get("/openapi.json")).json()
    repair_spec = spec["paths"]["/api/drills/{drill_id}/hosts/{host_id}/logs/repair"]
    assert {"get", "post"} <= set(repair_spec)
    alias_spec = spec["paths"]["/api/drills/{drill_id}/hosts/{host_id}/repair"]
    assert {"get", "post"} <= set(alias_spec)


# ---------------------------------------------------------------- 扫描纯函数边界


def test_scan_bytes_classification_edge_cases():
    from app.repair import (
        CLASS_BAD_NEWLINE_RECORD,
        CLASS_BAD_TAIL,
        CLASS_EMPTY,
        CLASS_HEALTHY,
        CLASS_MISSING_NEWLINE_COMPLETE,
        scan_bytes,
    )

    assert scan_bytes(b"").classification == CLASS_EMPTY
    assert scan_bytes(b"\n").classification == CLASS_HEALTHY  # 只有空行
    healthy = b'{"a":1}\n{"b":2}\n'
    s = scan_bytes(healthy)
    assert s.classification == CLASS_HEALTHY and s.good_line_count == 2

    # 完整 JSON（含非对象标量）缺换行 -> 仍按“内容完整，只补换行”
    s = scan_bytes(b'{"a":1}\n[1,2,3]')
    assert s.classification == CLASS_MISSING_NEWLINE_COMPLETE
    assert s.tail_offset == len(b'{"a":1}\n')

    # CRLF 且末行无 LF：json 容忍行尾 \r，判完整
    s = scan_bytes(b'{"a":1}\r\n{"b":2}\r')
    assert s.classification == CLASS_MISSING_NEWLINE_COMPLETE

    # 未换行坏尾
    s = scan_bytes(b'{"a":1}\n{"broken":')
    assert s.classification == CLASS_BAD_TAIL
    assert s.tail == b'{"broken":'

    # 已换行坏行 + 空行：行号按物理行计，偏移精确
    data = b'\n{"good":1}\n{bad line}\n'
    s = scan_bytes(data)
    assert s.classification == CLASS_BAD_NEWLINE_RECORD
    assert s.bad_record["line_number"] == 3
    assert s.bad_record["byte_offset"] == len(b'\n{"good":1}\n')

    # 第一条坏行优先于其后的任何状态（即使末尾还有坏尾）
    data = b'{bad1}\n{"good":1}\n{"tail-bad'
    s = scan_bytes(data)
    assert s.classification == CLASS_BAD_NEWLINE_RECORD
    assert s.bad_record["byte_offset"] == 0
