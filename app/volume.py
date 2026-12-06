"""共享卷持久化层。

演练中的“共享卷”是一个真实目录：Docker Compose 里它是命名卷
``shared-logs``，挂载到容器内 ``/data/shared``；本地直跑时默认是
``./data/shared``（可用环境变量 ``SHARED_VOLUME_DIR`` 覆盖）。

每台日志主机的每条已受理日志，在收尾落盘阶段以一行 JSON 追加到
``<root>/drills/<drill_id>/<host_id>.jsonl``，并 ``fsync``。
查询“共享卷上实际落盘的日志”时直接读这些文件，而不是读内存状态，
因此 API 返回的内容与卷上字节一致。
"""

from __future__ import annotations

import json
import os
import threading
from datetime import datetime
from pathlib import Path
from typing import Any

_SAFE = set("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_")


def _check_component(value: str, what: str) -> str:
    if not value or any(ch not in _SAFE for ch in value):
        raise ValueError(f"非法的 {what}: {value!r}")
    return value


def fsync_directory(path: Path) -> None:
    """fsync 目录，保证目录项变更（如隔离文件 rename）落盘。"""
    try:
        fd = os.open(str(path), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        # 某些文件系统（如部分网络/挂载）不支持目录 fsync，不影响数据文件本身。
        pass
    finally:
        os.close(fd)


class CorruptTailError(RuntimeError):
    """目标 JSONL 末行未以换行结束，存在无法与新追加记录分界的坏尾。

    追加写若直接进行，新记录会与残片粘在同一行；因此落盘层在拿到
    该文件的互斥锁后拒绝追加，交由日志修复流程处理。
    """

    def __init__(self, path: Path, size_bytes: int, last_byte: int | None):
        self.path = path
        self.size_bytes = size_bytes
        self.last_byte = last_byte
        super().__init__(
            f"JSONL 文件 {path} 末尾缺少换行（size={size_bytes}, "
            f"last_byte={last_byte!r}），存在未终结的末行残片；"
            "请先调用日志修复 API，修复前禁止向该文件追加新记录。"
        )


class VolumeStore:
    """对共享卷目录的薄封装；所有写操作都是追加式 JSONL。"""

    def __init__(self, root: str | Path):
        self.root = Path(root).expanduser()
        self.root.mkdir(parents=True, exist_ok=True)
        # 同一 JSONL 文件的“追加落盘”与“修复改写”必须串行：
        # append_record 可能跑在 asyncio.to_thread 的工作线程里，
        # 修复也在线程中执行，故用按绝对路径登记的 threading.Lock。
        self._locks_guard = threading.Lock()
        self._file_locks: dict[str, threading.Lock] = {}

    def file_lock(self, path: str | Path) -> threading.Lock:
        """返回某个卷内文件专用的互斥锁（同一路径全局唯一）。"""
        key = str(Path(path).expanduser().resolve())
        with self._locks_guard:
            lock = self._file_locks.get(key)
            if lock is None:
                lock = threading.Lock()
                self._file_locks[key] = lock
            return lock

    def drill_dir(self, drill_id: str) -> Path:
        _check_component(drill_id, "drill_id")
        path = self.root / "drills" / drill_id
        path.mkdir(parents=True, exist_ok=True)
        return path

    def host_log_path(self, drill_id: str, host_id: str) -> Path:
        """某演练某主机的 JSONL 路径（不创建任何目录/文件）。"""
        _check_component(drill_id, "drill_id")
        _check_component(host_id, "host_id")
        return self.root / "drills" / drill_id / f"{host_id}.jsonl"

    @staticmethod
    def _ensure_appendable(path: Path) -> None:
        """追加前置闸门：文件非空且最后一个字节不是 ``\\n`` 时拒绝写入。

        JSONL 以换行作为记录分界；末行没有换行意味着最后一段是未终结
        （可能完整、也可能是坏残片）。此时 O_APPEND 追加会把新记录与
        末段粘成一行，故必须先修复。空文件或已以换行结尾的文件可安全追加。
        """
        try:
            size = path.stat().st_size
        except FileNotFoundError:
            return
        if size == 0:
            return
        with path.open("rb") as fh:
            fh.seek(-1, os.SEEK_END)
            last = fh.read(1)
        if last != b"\n":
            raise CorruptTailError(path, size, last[0] if last else None)

    def append_record(self, drill_id: str, host_id: str, record: dict[str, Any]) -> Path:
        """把一条日志作为一行 JSON 追加到该主机的 JSONL 文件并落盘。"""
        path = self.host_log_path(drill_id, host_id)
        path.parent.mkdir(parents=True, exist_ok=True)
        line = json.dumps(record, ensure_ascii=False, sort_keys=True)
        with self.file_lock(path):
            self._ensure_appendable(path)
            with path.open("a", encoding="utf-8") as fh:
                fh.write(line + "\n")
                fh.flush()
                os.fsync(fh.fileno())
        return path

    @staticmethod
    def _read_jsonl(path: Path) -> list[dict[str, Any]]:
        records: list[dict[str, Any]] = []
        if not path.exists():
            return records
        with path.open("r", encoding="utf-8") as fh:
            for lineno, raw in enumerate(fh, start=1):
                raw = raw.strip()
                if not raw:
                    continue
                try:
                    records.append(json.loads(raw))
                except json.JSONDecodeError:  # 卷被外部写坏时也要能暴露出来
                    records.append({"_parse_error": True, "line": lineno, "raw": raw})
        return records

    def read_drill(self, drill_id: str) -> dict[str, Any]:
        """从共享卷磁盘回读某次演练的全部主机日志文件。"""
        _check_component(drill_id, "drill_id")
        drill_path = self.root / "drills" / drill_id
        files: list[dict[str, Any]] = []
        drill_dir_exists = drill_path.is_dir()
        if drill_dir_exists:
            for path in sorted(drill_path.glob("*.jsonl")):
                records = self._read_jsonl(path)
                files.append(
                    {
                        "host_id": path.stem,
                        "path": str(path.relative_to(self.root)),
                        "size_bytes": path.stat().st_size,
                        "record_count": len(records),
                        "records": records,
                    }
                )
        return {
            "drill_id": drill_id,
            "volume_root": str(self.root),
            "drill_dir_exists": drill_dir_exists,
            "file_count": len(files),
            "record_count": sum(f["record_count"] for f in files),
            "files": files,
        }

    def list_files(self) -> list[dict[str, Any]]:
        """列出共享卷上的全部文件（用于核对卷内容）。"""
        result: list[dict[str, Any]] = []
        for path in sorted(self.root.rglob("*")):
            if not path.is_file():
                continue
            stat = path.stat()
            result.append(
                {
                    "path": str(path.relative_to(self.root)),
                    "size_bytes": stat.st_size,
                    "mtime": datetime.fromtimestamp(stat.st_mtime).astimezone().isoformat(
                        timespec="seconds"
                    ),
                }
            )
        return result
