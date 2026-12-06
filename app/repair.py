"""共享卷 JSONL 末行损坏修复（按演练号 + 主机）。

值班场景：共享卷上某台主机的 ``<drill_id>/<host_id>.jsonl`` 断在最后一行。
本模块按**字节偏移**扫描文件，把磁盘状态分成四类，分别处置：

1. ``healthy`` / ``empty``：文件为空，或所有已换行记录都能解析为 JSON —— 不动。
2. ``complete_line_missing_newline``：最后一段（最后一个 ``\\n`` 之后）本身是
   完整 JSON，只是缺结尾换行 —— **只追加一个 ``\\n``**，已有字节一字不改。
3. ``bad_tail_unterminated``：最后一段无法解析且没有换行（半行残片/坏尾）——
   先把残片**原字节**写入隔离区（内容寻址命名，重试只留一份尾片），
   再把原文件截断到最后一个好换行之后；隔离写失败则原文件完全不动。
4. ``bad_record_with_newline``：存在**已带换行**的坏记录 —— 报出该坏行的
   字节偏移与行号，拒绝自动修复，文件原样保留（已成行记录不做猜测性删改）。

并发安全
--------
扫描 + 处置全程持有 ``VolumeStore.file_lock(path)`` 的同一路径锁，
与 ``VolumeStore.append_record`` 互斥；不同主机对应不同文件、不同锁，
因此修复 h1 时 h2 的落盘不受影响。追加落盘层另有“末字节必须是换行”的
闸门：坏尾未清除前，新记录绝不会被追加到残片后面粘成一行。

重启安全
--------
修复只依赖卷上文件与 ``drill_id/host_id``，不依赖 ``DrillManager`` 的
内存演练状态；服务重启后对旧文件同样可用，修复后原查询接口
``GET /api/drills/{id}/volume/logs`` 即可读回完整记录。
"""

from __future__ import annotations

import hashlib
import json
import os
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .engine import ApiError
from .volume import VolumeStore, fsync_directory

# 分类常量（同时作为 API 响应中的 classification/action 取值）。
CLASS_EMPTY = "empty"
CLASS_HEALTHY = "healthy"
CLASS_MISSING_NEWLINE_COMPLETE = "complete_line_missing_newline"
CLASS_BAD_TAIL = "bad_tail_unterminated"
CLASS_BAD_NEWLINE_RECORD = "bad_record_with_newline"

ACTION_NONE = "none"
ACTION_NEWLINE_APPENDED = "newline_appended"
ACTION_TAIL_QUARANTINED = "tail_quarantined"

QUARANTINE_DIRNAME = "quarantine"
_PREVIEW_LIMIT = 200


def _preview(raw: bytes) -> str:
    return raw.decode("utf-8", errors="replace")[:_PREVIEW_LIMIT]


@dataclass
class LineSpan:
    """一条以 ``\\n`` 终结的物理行（偏移均为相对文件起点的字节偏移）。"""

    line_number: int
    start: int
    end: int  # 换行符自身的偏移
    raw: bytes  # 不含换行符（可能含行尾 \\r）


@dataclass
class ScanReport:
    """对一个 JSONL 文件字节内容的扫描结论。"""

    data_len: int
    ends_with_newline: bool
    spans: list[LineSpan] = field(default_factory=list)
    tail_offset: int = 0
    tail: bytes = b""
    classification: str = CLASS_EMPTY
    good_line_count: int = 0
    bad_record: dict[str, Any] | None = None

    def to_diagnosis(self, drill_id: str, host_id: str, rel_path: str, exists: bool) -> dict[str, Any]:
        return {
            "drill_id": drill_id,
            "host_id": host_id,
            "path": rel_path,
            "exists": exists,
            "size_bytes": self.data_len,
            "ends_with_newline": self.ends_with_newline,
            "classification": self.classification,
            "good_terminated_lines": self.good_line_count,
            "tail": {
                "byte_offset": self.tail_offset,
                "byte_length": len(self.tail),
                "preview": _preview(self.tail) if self.tail else "",
            },
            "bad_record": self.bad_record,
            "recommended_actions": _recommended_actions(self.classification),
        }


def _recommended_actions(classification: str) -> list[str]:
    if classification == CLASS_MISSING_NEWLINE_COMPLETE:
        return ["append_newline"]
    if classification == CLASS_BAD_TAIL:
        return ["quarantine_tail_bytes", "truncate_original_to_last_good_newline"]
    if classification == CLASS_BAD_NEWLINE_RECORD:
        return ["report_byte_offset", "keep_file_unchanged", "manual_review"]
    return []


def scan_bytes(data: bytes) -> ScanReport:
    """按字节扫描 JSONL，给出分类与全部关键偏移（纯函数，便于自测）。"""
    n = len(data)
    report = ScanReport(data_len=n, ends_with_newline=n > 0 and data[-1] == 0x0A)

    spans: list[LineSpan] = []
    start = 0
    line_number = 0
    for offset, byte in enumerate(data):
        if byte == 0x0A:
            line_number += 1
            spans.append(
                LineSpan(
                    line_number=line_number,
                    start=start,
                    end=offset,
                    raw=data[start:offset],
                )
            )
            start = offset + 1
    report.spans = spans
    report.tail_offset = start
    report.tail = data[start:]

    # 1) 先检查所有“已换行”的物理行：第一条解析失败的非空行即阻塞项。
    #    （JSONL 记录约定为对象，但判定“坏记录”的唯一标准是 JSON 不可解析，
    #    与 VolumeStore._read_jsonl 的宽容回读保持一致。）
    for span in spans:
        stripped = span.raw.strip()
        if not stripped:
            continue  # 空行（含连续换行）不是坏记录，查询接口同样跳过
        try:
            json.loads(stripped)
        except (json.JSONDecodeError, UnicodeDecodeError):
            report.classification = CLASS_BAD_NEWLINE_RECORD
            report.bad_record = {
                "line_number": span.line_number,
                "byte_offset": span.start,
                "newline_offset": span.end,
                "byte_length": len(span.raw),
                "raw_preview": _preview(span.raw),
            }
            return report
        report.good_line_count += 1

    # 2) 已换行记录全部完好，再看未终结的最后一段。
    if not report.tail:
        report.classification = CLASS_EMPTY if n == 0 else CLASS_HEALTHY
        return report

    # 末段只要能解析为 JSON，就视为“内容完整、仅缺换行”（只补换行）；
    # 解析失败才是需要隔离的未换行坏尾。
    try:
        json.loads(report.tail)
    except (json.JSONDecodeError, UnicodeDecodeError):
        report.classification = CLASS_BAD_TAIL
    else:
        report.classification = CLASS_MISSING_NEWLINE_COMPLETE
    return report


@dataclass
class QuarantineInfo:
    """一次尾片隔离的结果。"""

    rel_path: str
    byte_length: int
    sha256: str
    reused: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "path": self.rel_path,
            "bytes": self.byte_length,
            "sha256": self.sha256,
            "reused": self.reused,
        }


class LogRepairer:
    """对 ``VolumeStore`` 上的单个主机 JSONL 执行诊断/修复。

    写盘原语（``_append_newline`` / ``_truncate_to`` / ``_quarantine_tail``）
    刻意做成可覆写方法，便于测试注入“落盘失败”。
    """

    def __init__(self, volume: VolumeStore):
        self.volume = volume

    # ------------------------------------------------------------- 路径
    def target_path(self, drill_id: str, host_id: str) -> Path:
        return self.volume.host_log_path(drill_id, host_id)

    def _rel(self, path: Path) -> str:
        return str(path.relative_to(self.volume.root))

    def _quarantine_dir(self, drill_id: str, host_id: str) -> Path:
        return (
            self.volume.root
            / QUARANTINE_DIRNAME
            / "drills"
            / drill_id
            / host_id
        )

    # ------------------------------------------------------------- 诊断
    def diagnose(self, drill_id: str, host_id: str) -> dict[str, Any]:
        path = self.target_path(drill_id, host_id)
        rel_path = self._rel(path)
        if not path.is_file():
            raise ApiError(
                404,
                "LOG_FILE_NOT_FOUND",
                f"卷上找不到日志文件 {rel_path}；请确认演练号与主机（h1/h2），"
                "或该主机尚未产生落盘文件。",
                {"path": rel_path, "drill_id": drill_id, "host_id": host_id},
            )
        with self.volume.file_lock(path):
            scan = scan_bytes(path.read_bytes())
        return scan.to_diagnosis(drill_id, host_id, rel_path, exists=True)

    # ------------------------------------------------------------- 修复
    def repair(self, drill_id: str, host_id: str) -> dict[str, Any]:
        path = self.target_path(drill_id, host_id)
        rel_path = self._rel(path)
        if not path.is_file():
            raise ApiError(
                404,
                "LOG_FILE_NOT_FOUND",
                f"卷上找不到日志文件 {rel_path}；没有可修复的对象。",
                {"path": rel_path, "drill_id": drill_id, "host_id": host_id},
            )

        q_info: QuarantineInfo | None = None
        bytes_added = 0
        tail_offset: int | None = None
        tail_bytes = 0
        classification_before: str

        with self.volume.file_lock(path):
            scan = scan_bytes(path.read_bytes())
            classification_before = scan.classification

            if scan.classification == CLASS_BAD_NEWLINE_RECORD:
                # 已换行的坏记录：只报偏移，绝不改写文件。
                bad = scan.bad_record or {}
                raise ApiError(
                    409,
                    "BAD_RECORD_WITH_NEWLINE",
                    f"{rel_path} 第 {bad.get('line_number')} 行是已带换行的坏 JSON 记录"
                    f"（字节偏移 {bad.get('byte_offset')}）；按规程不自动改写，文件原样保留，"
                    "请人工核对该记录后再处理。",
                    {
                        "path": rel_path,
                        "drill_id": drill_id,
                        "host_id": host_id,
                        **bad,
                        "preserved": True,
                    },
                )

            if scan.classification in (CLASS_HEALTHY, CLASS_EMPTY):
                action = ACTION_NONE
                changed = False
                message = "文件末行完整且均以换行终结，无需修复。"
            elif scan.classification == CLASS_MISSING_NEWLINE_COMPLETE:
                # 内容完整，只补换行：恰好追加 1 字节。
                try:
                    bytes_added = self._append_newline(path)
                except OSError as exc:
                    raise ApiError(
                        500,
                        "REPAIR_WRITE_FAILED",
                        f"补换行写盘失败，原文件未被修改: {exc!r}",
                        {
                            "path": rel_path,
                            "stage": "append_newline",
                            "cause": repr(exc),
                        },
                    ) from exc
                action = ACTION_NEWLINE_APPENDED
                changed = True
                message = "末行 JSON 内容完整但缺结尾换行，已仅追加一个换行符。"
            else:  # CLASS_BAD_TAIL：未换行的坏尾 -> 隔离原字节 -> 截断原文件
                tail = scan.tail
                tail_offset = scan.tail_offset
                tail_bytes = len(tail)
                # 第一步：隔离区落盘（失败则原文件不动）。
                try:
                    q_info = self._quarantine_tail(drill_id, host_id, tail)
                except OSError as exc:
                    raise ApiError(
                        500,
                        "QUARANTINE_WRITE_FAILED",
                        f"隔离尾片写入失败，原日志文件保持不动: {exc!r}",
                        {
                            "path": rel_path,
                            "stage": "quarantine_write",
                            "quarantine_dir": str(self._quarantine_dir(drill_id, host_id)),
                            "tail_offset": tail_offset,
                            "tail_bytes": tail_bytes,
                            "cause": repr(exc),
                        },
                    ) from exc
                # 第二步：截断原文件中的坏尾（隔离已 durable）。
                try:
                    self._truncate_to(path, tail_offset)
                except OSError as exc:
                    raise ApiError(
                        500,
                        "REPAIR_WRITE_FAILED",
                        f"隔离尾片已保存（{q_info.rel_path}），但截断原文件失败: {exc!r}；"
                        "重试修复会复用同一份尾片，不会产生重复隔离文件。",
                        {
                            "path": rel_path,
                            "stage": "truncate_tail",
                            "tail_offset": tail_offset,
                            "quarantine": q_info.to_dict(),
                            "cause": repr(exc),
                        },
                    ) from exc
                action = ACTION_TAIL_QUARANTINED
                changed = True
                message = (
                    f"未换行的坏尾（{tail_bytes} 字节，起始偏移 {tail_offset}）已原样隔离到 "
                    f"{q_info.rel_path}，原文件已截断到最后一个完好换行；此前完整记录全部保留。"
                )

        # 锁外做权威回读计数（只读），并再次确认文件末尾状态。
        after_scan = scan_bytes(path.read_bytes())
        readable = sum(
            1
            for rec in VolumeStore._read_jsonl(path)  # noqa: SLF001 - 同包持久化层读
            if not (isinstance(rec, dict) and rec.get("_parse_error"))
        )
        result: dict[str, Any] = {
            "drill_id": drill_id,
            "host_id": host_id,
            "path": rel_path,
            "changed": changed,
            "action": action,
            "classification_before": classification_before,
            "classification_after": after_scan.classification,
            "bytes_added": bytes_added,
            "tail_offset": tail_offset,
            "tail_bytes_quarantined": tail_bytes,
            "readable_records_after": readable,
            "ends_with_newline_after": after_scan.ends_with_newline,
            "quarantine": q_info.to_dict() if q_info is not None else None,
            "message": message,
        }
        return result

    # ------------------------------------------------------------- 写原语（可覆写）
    def _append_newline(self, path: Path) -> int:
        with path.open("ab") as fh:
            fh.write(b"\n")
            fh.flush()
            os.fsync(fh.fileno())
        return 1

    def _truncate_to(self, path: Path, offset: int) -> None:
        with path.open("r+b") as fh:
            fh.truncate(offset)
            fh.flush()
            os.fsync(fh.fileno())

    def _quarantine_tail(
        self, drill_id: str, host_id: str, tail: bytes
    ) -> QuarantineInfo:
        """把坏尾原字节写入内容寻址的隔离文件（原子 rename + fsync）。

        文件名含尾片 SHA-256：同一处损坏重试时路径不变；若文件已存在且
        字节一致则直接复用，保证“重试同一处损坏只留一份尾片”。
        """
        digest = hashlib.sha256(tail).hexdigest()
        qdir = self._quarantine_dir(drill_id, host_id)
        qdir.mkdir(parents=True, exist_ok=True)
        qpath = qdir / f"tail-{digest}.bin"

        reused = qpath.exists()
        if reused:
            if qpath.read_bytes() != tail:
                raise OSError(
                    f"隔离文件 {qpath} 已存在但内容与当前尾片不一致；"
                    "为避免覆盖证据，停止本次隔离。"
                )
            return QuarantineInfo(
                rel_path=self._rel(qpath),
                byte_length=len(tail),
                sha256=digest,
                reused=True,
            )

        tmp_path = qdir / f".tail-{digest[:16]}.tmp-{os.getpid()}-{threading.get_ident()}"
        try:
            with tmp_path.open("wb") as fh:
                fh.write(tail)  # 原字节，不做任何转码/补换行
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_path, qpath)
            fsync_directory(qdir)
        except BaseException:
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass
            raise
        return QuarantineInfo(
            rel_path=self._rel(qpath),
            byte_length=len(tail),
            sha256=digest,
            reused=False,
        )
