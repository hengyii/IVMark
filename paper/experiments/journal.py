# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""ODS 请求台账；调用方须在整个 coordinator 生命周期内持有 session_lock。

submit(request_id) 和 recover(instance_id) 返回带非空字符串 id 的实例；
wait(instance) 成功返回或抛异常；reconcile(request_id) 返回唯一实例的 ID、
实例对象或 None。对账不可证明实例存在时必须停止，不能据此重新提交。
仅保存 payload 的规范 JSON SHA-256，不保存 payload、SQL 或异常原文。
"""
from __future__ import annotations

from contextlib import contextmanager
from hashlib import sha256
import fcntl
import json
import os
import re
from pathlib import Path
import stat
from threading import Lock, RLock
from uuid import uuid4

from ivmark.errors import DataGenError

_SHA256 = re.compile(r"[0-9a-f]{64}")


class JournalError(DataGenError):
    """台账、回执或作业执行无法安全继续。"""


class JournalLockError(JournalError):
    """会话锁不可用；禁止并发协调。"""


def _path(value) -> Path:
    try:
        path = Path(value)
        if ".." in path.parts:
            raise ValueError
        return Path(os.path.abspath(path))
    except Exception:
        raise JournalError("路径无效，不允许父目录跳转") from None


@contextmanager
def _directory_fd(directory: Path, *, create=False):
    """逐级使用目录描述符，拒绝软链接；新建目录及其父目录均同步。"""
    path = _path(directory)
    fd = None
    try:
        fd = os.open(path.anchor, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        for name in path.parts[1:]:
            try:
                child = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            except FileNotFoundError:
                if not create:
                    raise
                try:
                    os.mkdir(name, mode=0o700, dir_fd=fd)
                except FileExistsError:
                    pass
                child = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
                try:
                    os.fsync(child)
                    os.fsync(fd)
                except BaseException:
                    os.close(child)
                    raise
            os.close(fd)
            fd = child
    except (Exception, KeyboardInterrupt):
        if fd is not None:
            os.close(fd)
        raise JournalError("目录不可用：缺失、软链接、同名冲突或同步失败") from None
    try:
        yield fd
    finally:
        os.close(fd)


def _file_stat(fd, name, *, allow_unlinked=False):
    try:
        info = os.stat(name, dir_fd=fd, follow_symlinks=False)
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(info.st_mode) or info.st_nlink not in ((0, 1) if allow_unlinked else (1,)):
        raise JournalError("文件必须是独立普通文件，拒绝软链接、硬链接及同名冲突")
    return info


def _check_open_file(parent, name, fd):
    opened = os.fstat(fd)
    current = _file_stat(parent, name)
    if (current is None or not stat.S_ISREG(opened.st_mode) or opened.st_nlink != 1
            or (opened.st_dev, opened.st_ino) != (current.st_dev, current.st_ino)):
        raise JournalError("文件在打开期间被替换，拒绝继续")


def _json_bytes(value) -> bytes:
    def check(item, active):
        if type(item) in (dict, list):
            if id(item) in active:
                raise ValueError
            active.add(id(item))
            if type(item) is dict:
                if any(type(key) is not str for key in item):
                    raise ValueError
                children = item.values()
            else:
                children = item
            for child in children:
                check(child, active)
            active.remove(id(item))
        elif item is not None and type(item) not in (str, int, float, bool):
            raise ValueError

    try:
        check(value, set())
        return json.dumps(value, ensure_ascii=False, sort_keys=True,
                          separators=(",", ":"), allow_nan=False).encode("utf-8")
    except Exception:
        raise JournalError("数据必须是有效的严格 JSON，不能包含循环、非有限数或非字符串键") from None


def atomic_write(path: Path, value) -> None:
    """同目录临时文件写入、文件 fsync、原子替换、目录 fsync；父目录须已存在。"""
    path = _path(path)
    data = _json_bytes(value)
    try:
        with _directory_fd(path.parent) as parent:
            _file_stat(parent, path.name)
            temporary = "." + path.name + "." + uuid4().hex + ".tmp"
            fd = None
            created = False
            try:
                fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                             0o600, dir_fd=parent)
                created = True
                remaining = memoryview(data)
                while remaining:
                    written = os.write(fd, remaining)
                    if written <= 0:
                        raise OSError
                    remaining = remaining[written:]
                os.fsync(fd)
                os.close(fd)
                fd = None
                _file_stat(parent, path.name)
                os.replace(temporary, path.name, src_dir_fd=parent, dst_dir_fd=parent)
                created = False
                os.fsync(parent)
            finally:
                if fd is not None:
                    os.close(fd)
                if created:
                    os.unlink(temporary, dir_fd=parent)
                    os.fsync(parent)
    except JournalError:
        raise
    except (Exception, KeyboardInterrupt):
        raise JournalError("原子 JSON 写入或持久化同步失败，禁止继续提交") from None


def _read_at(parent, name):
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError
            result[key] = value
        return result

    def invalid_constant(_):
        raise ValueError

    # macOS 并发原子替换时，路径 stat 也可能返回脱链旧 inode；仅快照读取允许。
    _file_stat(parent, name, allow_unlinked=True)
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
    try:
        opened = os.fstat(fd)
        # 原子替换可使已打开的旧文件脱链；描述符仍指向完整快照，无须重查路径。
        if not stat.S_ISREG(opened.st_mode) or opened.st_nlink not in (0, 1):
            raise JournalError("JSON 目标必须是普通文件，拒绝硬链接或同名冲突")
        with os.fdopen(fd, "r", encoding="utf-8", closefd=False) as stream:
            value = json.load(stream, object_pairs_hook=pairs, parse_constant=invalid_constant)
        if type(value) is not dict:
            raise ValueError
        _json_bytes(value)
        return value
    finally:
        os.close(fd)


def read_json(path: Path) -> dict:
    """严格读取对象；缺失、损坏、重复键及非法文件均报错，不回退为空台账。"""
    path = _path(path)
    try:
        with _directory_fd(path.parent) as parent:
            return _read_at(parent, path.name)
    except JournalError:
        raise
    except (Exception, KeyboardInterrupt):
        raise JournalError("JSON 读取失败：文件缺失、内容损坏或根节点不是对象") from None


@contextmanager
def session_lock(directory: Path, readonly=False):
    """非阻塞独占 .lock；只读模式要求路径和锁文件已存在，不进行创建或同步写。"""
    fd = None
    locked = False
    with _directory_fd(directory, create=not readonly) as parent:
        try:
            try:
                _file_stat(parent, ".lock")
                if readonly:
                    fd = os.open(".lock", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
                else:
                    try:
                        fd = os.open(".lock", os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                                     0o600, dir_fd=parent)
                    except FileExistsError:
                        fd = os.open(".lock", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
                _check_open_file(parent, ".lock", fd)
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                locked = True
                _check_open_file(parent, ".lock", fd)
                if not readonly:
                    os.fsync(fd)
                    os.fsync(parent)
            except (Exception, KeyboardInterrupt):
                raise JournalLockError("无法获取会话独占锁：已有协调器运行、锁缺失或路径不安全") from None
            yield
        finally:
            if fd is not None:
                try:
                    if locked:
                        fcntl.flock(fd, fcntl.LOCK_UN)
                except OSError:
                    raise JournalLockError("会话锁释放失败") from None
                finally:
                    os.close(fd)


def _identifier(value):
    if type(value) is not str or not value or value.strip() != value:
        raise JournalError("请求标识、作业键及实例 ID 必须为非空且无首尾空白的字符串")
    return value


def _instance_id(instance):
    try:
        return _identifier(instance.id)
    except (Exception, KeyboardInterrupt):
        raise JournalError("返回实例缺少有效 ID，禁止继续") from None


def _payload_hash(payload):
    if type(payload) is not dict:
        raise JournalError("请求 payload 必须是 JSON 对象")
    return sha256(_json_bytes(payload)).hexdigest()


def _validate(document):
    try:
        if (set(document) != {"version", "jobs"} or type(document["version"]) is not int
                or document["version"] != 1 or type(document["jobs"]) is not dict):
            raise ValueError
        requests, instances = set(), set()
        for key, job in document["jobs"].items():
            _identifier(key)
            if type(job) is not dict or set(job) != {"payload_hash", "attempts"}:
                raise ValueError
            digest = job["payload_hash"]
            if type(digest) is not str or _SHA256.fullmatch(digest) is None:
                raise ValueError
            history = job["attempts"]
            if type(history) is not list or not history:
                raise ValueError
            for number, attempt in enumerate(history, 1):
                if (type(attempt) is not dict
                        or set(attempt) != {"attempt", "request_id", "instance_id", "status"}
                        or type(attempt["attempt"]) is not int or attempt["attempt"] != number):
                    raise ValueError
                request = _identifier(attempt["request_id"])
                if request in requests:
                    raise ValueError
                requests.add(request)
                status, iid = attempt["status"], attempt["instance_id"]
                if status not in ("SUBMITTING", "WAITING", "DONE", "FAILED"):
                    raise ValueError
                if number < len(history) and status != "FAILED":
                    raise ValueError
                if status == "SUBMITTING":
                    if iid is not None:
                        raise ValueError
                else:
                    _identifier(iid)
                    if iid in instances:
                        raise ValueError
                    instances.add(iid)
    except Exception:
        raise JournalError("请求台账格式损坏、记录冲突或状态不合法，禁止覆盖或重新提交") from None


class PersistentJobs:
    """持久请求日志。跨对象、跨进程互斥由外层 session_lock 负责。"""

    def __init__(self, directory: Path):
        self.directory = _path(directory)
        self.path = self.directory / "jobs.json"
        self._mutex = RLock()
        self._running = Lock()
        self._blocked = False
        self._seen = False
        with _directory_fd(self.directory, create=True):
            pass
        self._load()

    def _load(self):
        if self._blocked:
            raise JournalError("当前台账对象已受阻，请在独占锁内重新打开并核对持久记录")
        try:
            with _directory_fd(self.directory) as parent:
                if _file_stat(parent, "jobs.json") is None:
                    if self._seen:
                        raise JournalError("已存在的请求台账丢失，禁止重新提交")
                    return {"version": 1, "jobs": {}}
                document = _read_at(parent, "jobs.json")
            _validate(document)
            self._seen = True
            return document
        except JournalError:
            raise
        except (Exception, KeyboardInterrupt):
            raise JournalError("请求台账读取失败，禁止覆盖或重新提交") from None

    def _save(self, document):
        try:
            _validate(document)
            atomic_write(self.path, document)
            self._seen = True
        except BaseException:
            self._blocked = True
            raise JournalError("请求台账持久化失败，当前对象停止运行，请重新打开核对") from None

    def child(self, name):
        if (type(name) is not str or not name or name.startswith("/")
                or any(part in ("", ".", "..") for part in name.split("/"))):
            raise JournalError("Invalid child journal scope")
        return PersistentJobs(self.directory / name)

    @property
    def records(self):
        with self._mutex:
            return self._load()["jobs"]

    @property
    def attempts(self) -> int:
        """全部作业已持久化的提交尝试总数，包含历史失败和回执未知的尝试。"""
        with self._mutex:
            return sum(len(job["attempts"]) for job in self._load()["jobs"].values())

    @staticmethod
    def _find(document, request_id):
        for job in document["jobs"].values():
            for attempt in job["attempts"]:
                if attempt["request_id"] == request_id:
                    return attempt
        raise JournalError("未知 request_id，拒绝记录实例回执")

    def record_instance(self, request_id, instance_id) -> None:
        """供 on_instance_create 回调使用；返回前确保回执已可靠落盘。"""
        with self._mutex:
            try:
                _identifier(request_id)
                _identifier(instance_id)
                document = self._load()
                attempt = self._find(document, request_id)
                if attempt["instance_id"] is not None:
                    if attempt["instance_id"] != instance_id:
                        raise JournalError("同一 request_id 收到不一致的实例 ID，停止运行")
                    return
                attempt.update(instance_id=instance_id, status="WAITING")
                self._save(document)
            except BaseException:
                self._blocked = True
                raise

    def _finish(self, request_id, status):
        with self._mutex:
            document = self._load()
            attempt = self._find(document, request_id)
            if attempt["status"] != "WAITING":
                raise JournalError("请求不处于等待状态，禁止写入终态")
            attempt["status"] = status
            self._save(document)

    def run(self, key, payload, submit, recover, wait, reconcile=None) -> str:
        """新请求先落盘；已知 ID 恢复等待；仅明确 FAILED 的下一次调用可重试。"""
        if not self._running.acquire(blocking=False):
            raise JournalLockError("同一请求台账不允许并发或重入运行")
        try:
            return self._run(key, payload, submit, recover, wait, reconcile)
        finally:
            self._running.release()

    def _run(self, key, payload, submit, recover, wait, reconcile):
        _identifier(key)
        digest = _payload_hash(payload)
        if (not all(callable(fn) for fn in (submit, recover, wait))
                or (reconcile is not None and not callable(reconcile))):
            raise JournalError("作业提交、恢复、等待及对账接口必须可调用")
        with self._mutex:
            document = self._load()
            job = document["jobs"].get(key)
            if job is not None and job["payload_hash"] != digest:
                raise JournalError("相同作业键的 payload hash 漂移，禁止提交或回放")
            if job is None:
                job = {"payload_hash": digest, "attempts": []}
                document["jobs"][key] = job
            fresh = not job["attempts"] or job["attempts"][-1]["status"] == "FAILED"
            if fresh:
                job["attempts"].append({"attempt": len(job["attempts"]) + 1,
                                        "request_id": uuid4().hex, "instance_id": None,
                                        "status": "SUBMITTING"})
                self._save(document)
            attempt = job["attempts"][-1]
            request_id, iid = attempt["request_id"], attempt["instance_id"]
            if attempt["status"] == "DONE":
                return iid
        if fresh:
            try:
                instance = submit(request_id)
            except BaseException as error:
                raise JournalError(
                    f"作业提交未正常返回 ({type(error).__name__})，保留请求和已记录回执，禁止盲目重发"
                ) from None
            iid = _instance_id(instance)
            self.record_instance(request_id, iid)
        else:
            if iid is None:
                if reconcile is None:
                    raise JournalError("提交回执未知且无可靠对账接口，禁止重新提交")
                try:
                    matched = reconcile(request_id)
                except BaseException:
                    raise JournalError("提交回执对账失败，保留原请求，禁止重新提交") from None
                if matched is None:
                    raise JournalError("对账未找到唯一确定的实例，禁止重新提交")
                iid = _identifier(matched) if type(matched) is str else _instance_id(matched)
                self.record_instance(request_id, iid)
            try:
                instance = recover(iid)
            except BaseException:
                raise JournalError("已知实例恢复失败，保留原 ID 和等待状态") from None
            self.record_instance(request_id, _instance_id(instance))
        try:
            wait(instance)
        except BaseException:
            failed = False
            try:
                failed = instance.is_terminated() is True and instance.is_successful() is False
            except BaseException:
                pass
            if failed:
                self._finish(request_id, "FAILED")
                raise JournalError("实例已确认终态失败；已保留本次记录，下次相同请求可重试") from None
            raise JournalError("等待被中断或状态不确定，保留实例 ID 和等待状态，禁止重新提交") from None
        self._finish(request_id, "DONE")
        return iid



from io import BytesIO
from urllib.parse import urlsplit
from datetime import datetime, timezone
from threading import Condition
import time

# Only the immutable-resource journal is public. The SQL document backend is retired.
VERSION = "paper-resource-journal-v1"
MAX_DOCUMENT_BYTES = 256 * 1024
MAX_KEY_BYTES = 512
MAX_KEYS = 1024
MAX_LOCK_BYTES = 4096
MAX_VERSION_BYTES = MAX_DOCUMENT_BYTES + 4096
MAX_HEAD_BYTES = 4096
_SHA = re.compile(r"[0-9a-f]{64}\Z")
_KEY_SHA = re.compile(r"[0-9a-f]{32}\Z")
_MISSING = object()
_COLUMNS = [{"name": n, "type": k, "nullable": False}
            for n, k in (("entry_key", "STRING"), ("revision", "BIGINT"), ("document", "STRING"))]

def _no_such_object():
    from odps.errors import NoSuchObject
    return NoSuchObject

class _MetadataSQL:
    # Lazy import prevents an import cycle; no core SQL dependency.
    def __getattr__(self, name):
        from . import odps
        return getattr(odps, name)

sql = _MetadataSQL()

def _key(value, *, prefix=False):
    if prefix and value == "":
        return value
    _identifier(value)
    if len(value.encode("utf-8")) > MAX_KEY_BYTES:
        raise JournalError("METADATA_BLOCKED: control key is too large")
    sql.literal(value)
    return value


def _scope(value):
    _key(value)
    if any(part in ("", ".", "..") for part in value.split("/")) or "\\" in value:
        raise JournalError("METADATA_BLOCKED: scope must contain unambiguous relative segments")
    return value


def _document(value):
    if type(value) is not dict:
        raise JournalError("METADATA_BLOCKED: control document must be a JSON object")
    data = _json_bytes(value)
    if len(data) > MAX_DOCUMENT_BYTES:
        raise JournalError("METADATA_BLOCKED: control document exceeds the bounded metadata limit")
    return data.decode("utf-8")


class RemoteJobs(PersistentJobs):
    """Only storage is overridden; run/attempts/record_instance gates are inherited."""

    def __init__(self, store, scope):
        self.store, self.scope = store, _scope(scope)
        self._key = _key("jobs/" + self.scope)
        # Deliberately do NOT call PersistentJobs.__init__ (it creates directories).
        # No fake Path/directory: the only storage address is store + scope.
        self._mutex = store._mutex(self._key)
        self._running = store._running_lock(self._key)
        self._blocked = False
        self._seen = False
        with self._mutex:
            self._load()

    def child(self, name):
        _scope(name)
        return RemoteJobs(self.store, self.scope + "/" + name)

    @property
    def records(self):
        with self._mutex:
            return self._load()["jobs"]

    def _load(self):
        if self._blocked:
            raise JournalError("current journal object is blocked; reopen under exclusive lock and reconcile")
        try:
            document = self.store.read(self._key, _MISSING)
            if document is _MISSING:
                if self._seen:
                    raise JournalError("previously existing request journal disappeared; never resubmit")
                return {"version": 1, "jobs": {}}
            _validate(document)
            self.store._observe_jobs(self._key, document)
            self._seen = True
            return document
        except JournalError:
            raise
        except (Exception, KeyboardInterrupt):
            raise JournalError("remote request journal read failed; never overwrite or resubmit") from None

    def _save(self, document):
        try:
            _validate(document)
            self.store.write(self._key, document)
            self.store._observe_jobs(self._key, document)
            self._seen = True
        except BaseException as exc:
            self._blocked = True
            raise JournalError("remote request journal persistence failed; stop and reopen to reconcile") from exc


class _ResourceLease:
    def __init__(self, client, table):
        sql.identifier(table)
        self.client = client
        self.odps = client.odps
        self._table = table
        self._project = self.odps.project
        self._schema = self.odps.schema
        self._endpoint = self.odps.endpoint
        sql.identifier(self._project)
        if self._schema is not None:
            sql.identifier(self._schema)
        endpoint = urlsplit(self._endpoint)
        if (endpoint.scheme not in ("http", "https") or not endpoint.hostname
                or endpoint.username or endpoint.password or endpoint.query or endpoint.fragment
                or any(c.isspace() for c in self._endpoint)):
            raise ValueError("endpoint must be an HTTP(S) address without credentials, query or fragment")
        self._hints = sql.hints(client.default_hints)
        self._identity = {"project": self._project, "schema": self._schema,
                          "endpoint": self._endpoint, "table": self._table}
        self._digest = sha256(_json_bytes(self._identity)).hexdigest()
        self._marker = VERSION + ":" + self._digest
        self._lock_name = "paper_state_lock_" + self._digest
        self._lease_mutex = RLock()
        self._registry_mutex = RLock()
        self._mutexes = {}
        self._running_locks = {}
        # Only transient observations; reopening reads all authoritative state from ODPS.
        self._observed = {}
        self._pending_journals = set()
        self._token = None
        self._created = False
        self._uncertain = False
        self._ready = False
        self._diagnostics = []
        self._timings = []

    def _diagnose(self, stage, **fields):
        event = {"at_utc": datetime.now(timezone.utc).isoformat(), "stage": stage,
                 "identity_sha256": self._digest, **fields}
        event = {k: v for k, v in event.items() if k not in ("error_message", "execution_error_message")}
        name = "ods_diag_" + self._digest[:32] + "_" + uuid4().hex
        try:
            self.odps.create_resource(name, "file", fileobj=BytesIO(_json_bytes(event)),
                                      comment="ods-control-diagnostic-v1:" + self._digest, **self._address())
            self._diagnostics.append(name)
            return name
        except BaseException:
            return None

    @property
    def uncertain(self):
        return self._uncertain

    def _context(self):
        stop = getattr(self.client, "_paper_stop", None)
        if stop is not None:
            stop.check()
        if (self.client.odps is not self.odps or self.odps.project != self._project
                or self.odps.schema != self._schema or self.odps.endpoint != self._endpoint):
            raise JournalError("IDENTITY_BLOCKED: client endpoint/project/schema has changed")

    def identity(self):
        self._context()
        return dict(self._identity)

    def _address(self):
        return {"project": self._project, "schema": self._schema}

    def _mutex(self, key):
        with self._registry_mutex:
            return self._mutexes.setdefault(key, RLock())

    def _running_lock(self, key):
        with self._registry_mutex:
            return self._running_locks.setdefault(key, Lock())

    def _observe_jobs(self, key, document):
        pending = any(job["attempts"][-1]["status"] in ("SUBMITTING", "WAITING")
                      for job in document["jobs"].values())
        with self._registry_mutex:
            if pending:
                self._pending_journals.add(key)
            else:
                self._pending_journals.discard(key)

    def _execute(self, statement):
        self._context()
        request = uuid4().hex
        sql_hash = sha256(statement.encode("utf-8")).hexdigest()
        marked = "-- " + self._marker + " request=" + request + "\n" + sql.checked(statement)
        observed = []
        started = time.monotonic()
        self._diagnose("metadata_sql_intent", request_id=request, sql_sha256=sql_hash, operation=statement.split()[0])
        def remember(iid):
            _identifier(iid)
            observed.append(iid)
            self._diagnose("metadata_sql_instance", request_id=request, instance_id=iid, sql_sha256=sql_hash)
        try:
            instance = self.odps.run_sql(marked, project=self._project, default_schema=self._schema,
                                        hints=dict(self._hints), priority=1, on_instance_create=remember)
            if not observed:
                remember(instance.id)
            submitted = time.monotonic()
            timeout = getattr(self.client, "_sql_timeout", 3600)
            stop = getattr(self.client, "_paper_stop", None)
            if stop is not None:
                timeout = min(timeout, max(1, stop.deadline - time.time()))
            instance.wait_for_success(timeout=timeout)
            self._context()
            elapsed = time.monotonic() - started
            self._timings.append({"phase": "metadata_sql", "elapsed_seconds": elapsed})
            self._diagnose("metadata_sql_complete", request_id=request, instance_id=instance.id, sql_sha256=sql_hash,
                           submit_seconds=submitted - started, elapsed_seconds=elapsed)
            return instance
        except BaseException as exc:
            self._diagnose("metadata_sql_error", request_id=request, instance_id=observed[-1] if observed else None,
                           sql_sha256=sql_hash, error_type=type(exc).__name__, error_message=str(exc),
                           elapsed_seconds=time.monotonic() - started)
            raise

    def _assert_table(self):
        self._context()
        table = self.odps.get_table(self._table, **self._address())
        table.reload()
        if table.comment != self._marker:
            raise JournalError("OWNERSHIP_BLOCKED: unknown remote state table comment; never overwrite")
        schema = table.table_schema
        actual = [(c.name, re.sub(r"\s+", "", str(c.type)).upper(), c.nullable)
                  for c in schema.columns]
        expected = [(c["name"], c["type"], c["nullable"]) for c in _COLUMNS]
        if schema.partitions or actual != expected:
            raise JournalError("SCHEMA_BLOCKED: state table columns/partitions do not match")
        table.reload_extend_info()
        primary_key = table.primary_key or []
        if isinstance(primary_key, str):
            primary_key = [part.strip() for part in primary_key.split(",") if part.strip()]
        if list(primary_key) != ["entry_key"] or table.is_transactional is not True:
            raise JournalError("SCHEMA_BLOCKED: state table must be transactional with entry_key PK")
        if table.is_virtual_view or table.is_materialized_view:
            raise JournalError("SCHEMA_BLOCKED: state object must be a physical table")
        if table.lifecycle not in (None, -1, 0):
            raise JournalError("SCHEMA_BLOCKED: persistent control table must not have a lifecycle")
        self._context()

    def _lock_content(self):
        self._context()
        resource = self.odps.get_resource(self._lock_name, **self._address())
        resource.reload()
        kind = getattr(resource.type, "value", resource.type)
        if str(kind).lower() != "file" or resource.comment != self._marker:
            raise JournalLockError("LOCK_BLOCKED: unknown resource type/identity")
        if type(resource.size) is not int or not 0 < resource.size <= MAX_LOCK_BYTES:
            raise JournalLockError("LOCK_BLOCKED: resource is not bounded control metadata")
        # SDK's resource objects are cached; callers serialize open/read with _lease_mutex.
        # stream=True uses an in-memory streaming buffer, never a local state file.
        with resource.open("rb", stream=True) as stream:
            content = stream.read(MAX_LOCK_BYTES + 1)
        if type(content) is not bytes or len(content) != resource.size:
            raise JournalLockError("LOCK_BLOCKED: resource content is incomplete")
        self._context()
        return content

    def _require_token(self):
        if self._uncertain or self._token is None or not self._created:
            raise JournalLockError("LOCK_BLOCKED: no confirmed current writer token")
        try:
            self._context()
            if self._lock_content() != self._token:
                raise ValueError
        except BaseException:
            self._uncertain = True
            raise JournalLockError("LOCK_BLOCKED: writer ownership lost or unknown; preserve resource") from None

    @contextmanager
    def lock(self):
        """Nonblocking atomic resource claim; never delete or adopt another writer's lock."""
        with self._lease_mutex:
            self._context()
            if self._uncertain or self._token is not None:
                raise JournalLockError("LOCK_BLOCKED: store already locked or uncertain; manual confirmation required")
            token = _json_bytes({"writer_token": uuid4().hex, "identity_sha256": self._digest,
                                 "version": VERSION})
            created = False
            try:
                # Resources.create supplies overwrite=False; passing it again duplicates the keyword.
                self.odps.create_resource(self._lock_name, "file", fileobj=BytesIO(token),
                                          comment=self._marker, **self._address())
                created = True
            except BaseException:
                # A lost create response may ONLY be recovered by this exact new token.
                pass
            try:
                content = self._lock_content()
            except BaseException:
                self._uncertain = True
                raise JournalLockError("LOCK_BLOCKED: create ownership unknown; retain resource for manual confirmation") from None
            if content != token:
                if created:
                    self._uncertain = True
                raise JournalLockError("LOCK_BLOCKED: resource belongs to another writer; never claim/delete")
            self._token, self._created = token, True
        try:
            yield self
        finally:
            with self._lease_mutex:
                if self._uncertain:
                    raise JournalLockError("LOCK_BLOCKED: indeterminate metadata/ownership; lock retained, manual confirmation required")
                with self._registry_mutex:
                    pending = bool(self._pending_journals)
                if pending:
                    self._uncertain = True
                    raise JournalLockError("LOCK_BLOCKED: original jobs are unresolved; lock retained until their receipts are reconciled")
                self._require_token()
                try:
                    self.odps.delete_resource(self._lock_name, **self._address())
                except BaseException:
                    self._uncertain = True
                    raise JournalLockError("LOCK_BLOCKED: own lock deletion receipt unknown; manual confirmation required") from None
                self._token, self._created = None, False

    def attach(self):
        self._ready = False
        self._assert_table()
        self._ready = True

    def initialize(self):
        if self._token is None:
            with self.lock():
                self._initialize()
        else:
            self._initialize()

    def _initialize(self):
        with self._lease_mutex:
            self._require_token()
            self._ready = False
            try:
                exists = self.odps.exist_table(self._table, **self._address())
                if exists:
                    self._assert_table()
                else:
                    statement = sql.create_table(self._table, _COLUMNS, self._marker,
                                                 ["entry_key"], sql.properties({
                                                     "transactional": "true", "write.bucket.num": "1"}))
                    # No IF NOT EXISTS, replacement, lifecycle, or local journal.
                    try:
                        self._require_token()
                        self._execute(statement)
                    except BaseException:
                        # A matching physical table proves this idempotent initialization.
                        pass
                    try:
                        self._assert_table()
                    except BaseException:
                        self._uncertain = True
                        raise JournalError("INITIALIZE_BLOCKED: CREATE result unconfirmed; preserve lock") from None
                self._ready = True
            except JournalError:
                raise
            except (Exception, KeyboardInterrupt):
                raise JournalError("INITIALIZE_BLOCKED: table metadata could not be verified") from None

    def read(self, key, default=None):
        key = _key(key)
        with self._mutex(key):
            row = self._fetch(key)
            previous = self._observed.get(key)
            if row is None and previous is not None:
                raise JournalError("METADATA_BLOCKED: previously observed control entry disappeared")
            observation = None if row is None else (row[0], sha256(row[1].encode("utf-8")).hexdigest())
            if previous is not None and row is not None and (
                    row[0] < previous[0] or (row[0] == previous[0] and observation[1] != previous[1])):
                raise JournalError("METADATA_BLOCKED: revision regressed or document changed without revision")
            self._observed[key] = observation
            return default if row is None else row[2]

    def exists(self, key):
        return self.read(key, _MISSING) is not _MISSING

    def jobs(self, scope):
        return RemoteJobs(self, scope)


def _object(data, limit):
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError
            result[key] = value
        return result

    def invalid(_):
        raise ValueError

    try:
        if type(data) is not bytes or not 0 < len(data) <= limit:
            raise ValueError
        value = json.loads(data.decode("utf-8"), object_pairs_hook=pairs, parse_constant=invalid)
        if type(value) is not dict or _json_bytes(value) != data:
            raise ValueError
        return value
    except Exception:
        raise JournalError("METADATA_BLOCKED: resource is not strict, canonical, bounded object JSON") from None


class ResourceJournal(_ResourceLease):
    """One backend: immutable resources with an atomic root lease and owned namespace marker.

    No per-document SQL or filesystem access. The private lease helper retains
    physical marker validation; it is not an additional public storage backend.
    """

    def __init__(self, client, table):
        super().__init__(client, table)
        # Same exact four-field identity and root name, but incompatible table /
        # resource ownership markers. Existing SQL-state tables cannot attach.
        self._marker = VERSION + ":" + self._digest
        self._resource_prefix = "pdoc_" + self._digest + "_"
        # A head-only prefix keeps list_resources from enumerating all versions.
        self._head_prefix = self._resource_prefix + "head_"
        self._token_io_mutex = RLock()
        self._resource_mutexes = {}
        self._write_condition = Condition(self._lease_mutex)
        self._active_writes = 0
        self._closing = False

    def _resource_mutex(self, name):
        with self._registry_mutex:
            return self._resource_mutexes.setdefault(name, RLock())

    def _lock_content(self):
        # PyODPS caches models: serialize reload/open of the root resource only,
        # without holding _lease_mutex during concurrent document resource I/O.
        with self._token_io_mutex:
            found = self._resource(self._lock_name, MAX_LOCK_BYTES)
            if found is None:
                raise JournalLockError("LOCK_BLOCKED: root resource disappeared")
            return found[0]

    def _require_token(self):
        with self._token_io_mutex:
            super()._require_token()
            if self._uncertain:
                raise JournalLockError("LOCK_BLOCKED: metadata became uncertain; preserve root resource")

    @contextmanager
    def lock(self):
        # The parent still owns atomic creation, ownership checks, pending-job
        # gating and deletion. Pins prevent its finally from deleting mid-PUT.
        with super().lock():
            with self._write_condition:
                self._closing = False
            try:
                yield self
            finally:
                with self._write_condition:
                    self._closing = True
                    try:
                        while self._active_writes:
                            self._write_condition.wait()
                    except BaseException:
                        self._uncertain = True
                        raise

    @contextmanager
    def _write_pin(self):
        with self._write_condition:
            self._context()
            if self._closing or self._uncertain or self._token is None or not self._created:
                raise JournalLockError("LOCK_BLOCKED: no open, confirmed writer lease")
            self._active_writes += 1
        try:
            self._require_token()
            yield
        finally:
            with self._write_condition:
                self._active_writes -= 1
                self._write_condition.notify_all()

    def _fail_closed(self):
        with self._lease_mutex:
            self._uncertain = True

    def _require_ready(self):
        # initialize / attach retain the parent's full physical-table ownership
        # checks. The table is only a namespace marker, not document storage.
        self._context()
        if not self._ready:
            raise JournalError("METADATA_BLOCKED: initialize or attach the resource state namespace first")

    def _head_name(self, key):
        return self._head_prefix + sha256(key.encode("utf-8")).hexdigest()[:32]

    def _version_name(self, key, revision):
        return (self._resource_prefix + sha256(key.encode("utf-8")).hexdigest()[:32]
                + "_r" + format(revision, "020d"))

    def _resource(self, name, limit):
        """Return a verified streaming snapshot and transient SDK model, or absence."""
        self._context()
        with self._resource_mutex(name):
            try:
                resource = self.odps.get_resource(name, **self._address())
                resource.reload()
            except _no_such_object():
                self._context()
                return None
            kind = getattr(resource.type, "value", resource.type)
            if str(kind).lower() != "file" or resource.comment != self._marker:
                raise JournalError("OWNERSHIP_BLOCKED: unknown resource type/owner; never overwrite")
            size = resource.size
            if type(size) is not int or not 0 < size <= limit:
                raise JournalError("METADATA_BLOCKED: resource exceeds bounded metadata limit")
            # open(stream=True) redundantly reloads size and requests a 64 MiB chunk.
            with resource.parent.read_resource(resource, offset=0, read_size=limit + 1) as stream:
                data = stream.read(limit + 1)
                complete = stream.is_eof is True
            if type(data) is not bytes or len(data) != size or not complete:
                raise JournalError("METADATA_BLOCKED: incomplete resource snapshot")
            self._context()
            return data, resource

    def _envelope(self, value, key, revision):
        if (value.get("version") != VERSION or value.get("identitySha") != self._digest
                or type(value.get("key")) is not str or value["key"] != key
                or type(value.get("revision")) is not int or value["revision"] != revision
                or not 0 < revision < 2**63
                or type(value.get("contentSha")) is not str
                or _SHA.fullmatch(value["contentSha"]) is None):
            raise JournalError("METADATA_BLOCKED: resource identity/key/revision/hash conflict")

    def _head(self, key):
        found = self._resource(self._head_name(key), MAX_HEAD_BYTES)
        if found is None:
            return None, None
        value = _object(found[0], MAX_HEAD_BYTES)
        revision = value.get("revision")
        self._envelope(value, key, revision)
        if (set(value) != {"version", "identitySha", "key", "revision", "versionResourceName", "contentSha"}
                or value["versionResourceName"] != self._version_name(key, revision)):
            raise JournalError("METADATA_BLOCKED: invalid published version pointer")
        return value, found[1]

    def _version(self, key, revision):
        found = self._resource(self._version_name(key, revision), MAX_VERSION_BYTES)
        if found is None:
            return None
        value = _object(found[0], MAX_VERSION_BYTES)
        self._envelope(value, key, revision)
        if set(value) != {"version", "identitySha", "key", "revision", "document", "contentSha"}:
            raise JournalError("METADATA_BLOCKED: invalid immutable version envelope")
        text = _document(value["document"])
        if sha256(text.encode("utf-8")).hexdigest() != value["contentSha"]:
            raise JournalError("METADATA_BLOCKED: immutable document SHA mismatch")
        return revision, text, value["document"]

    def _fetch(self, key):
        self._require_ready()
        head, _ = self._head(key)
        if head is None:
            # Every valid history starts at r1. Its presence proves that absence
            # of a head is NOT a fresh key, including after a new-client reopen.
            if self._version(key, 1) is not None:
                raise JournalError("METADATA_BLOCKED: missing head/unpublished immutable version; manual reconciliation required")
            return None
        row = self._version(key, head["revision"])
        if row is None or sha256(row[1].encode("utf-8")).hexdigest() != head["contentSha"]:
            raise JournalError("METADATA_BLOCKED: published version missing or conflicting; never read an orphan")
        return row

    def read(self, key, default=None):
        key = _key(key)
        started = time.monotonic()
        try:
            return super().read(key, default)
        except BaseException as error:
            self._diagnose("resource_control_read_error", key=key, error_type=type(error).__name__, error_message=str(error))
            if self._ready:
                self._fail_closed()
            if isinstance(error, JournalError):
                raise
            raise JournalError("METADATA_BLOCKED: published resource read unconfirmed/regressed; never reset state") from error
        finally:
            self._timings.append({"phase": "control_read", "elapsed_seconds": time.monotonic() - started})

    def list_keys(self, prefix):
        prefix = _key(prefix, prefix=True)
        self._require_ready()
        try:
            keys, seen = [], set()
            self._context()
            for index, resource in enumerate(self.odps.list_resources(
                    prefix=self._head_prefix, **self._address())):
                if index >= MAX_KEYS:
                    raise JournalError("METADATA_BLOCKED: key listing exceeds bounded metadata limit")
                name = resource.name
                if (type(name) is not str or not name.startswith(self._head_prefix)
                        or _KEY_SHA.fullmatch(name[len(self._head_prefix):]) is None or name in seen):
                    raise JournalError("METADATA_BLOCKED: invalid/duplicate head resource listing")
                seen.add(name)
                found = self._resource(name, MAX_HEAD_BYTES)
                if found is None:
                    raise JournalError("METADATA_BLOCKED: listed head disappeared")
                value = _object(found[0], MAX_HEAD_BYTES)
                key = _key(value.get("key"))
                self._envelope(value, key, value.get("revision"))
                if (self._head_name(key) != name
                        or set(value) != {"version", "identitySha", "key", "revision", "versionResourceName", "contentSha"}
                        or value["versionResourceName"] != self._version_name(key, value["revision"])):
                    raise JournalError("METADATA_BLOCKED: head hash collision or invalid pointer")
                if key.startswith(prefix):
                    keys.append(key)
            self._context()
            if len(keys) != len(set(keys)):
                raise JournalError("METADATA_BLOCKED: duplicate logical keys")
            return sorted(keys)
        except BaseException as error:
            self._fail_closed()
            if isinstance(error, JournalError):
                raise
            raise JournalError("METADATA_BLOCKED: bounded head listing unconfirmed; never list the whole project") from None

    def _publish(self, key, before, head, data):
        name = self._head_name(key)
        with self._resource_mutex(name):
            current, resource = self._head(key)
            observation = None if current is None else (current["revision"], current["contentSha"])
            if observation != before:
                raise JournalError("METADATA_BLOCKED: head changed before publication; never overwrite")
            self._require_token()
            try:
                if resource is None:
                    self.odps.create_resource(name, "file", fileobj=BytesIO(data),
                                              comment=self._marker, **self._address())
                else:
                    resource.update(file_obj=BytesIO(data))
            except Exception as error:
                self._diagnose("resource_head_rpc_error", key=key, expected_revision=head["revision"],
                               error_type=type(error).__name__, error_message=str(error))
            confirmed, _ = self._head(key)
            if confirmed != head:
                diagnostic = self._diagnose("resource_head_confirmation_error", key=key, expected_revision=head["revision"],
                    actual_revision=confirmed["revision"] if confirmed else None,
                    expected_sha256=head["contentSha"], actual_sha256=confirmed["contentSha"] if confirmed else None)
                raise JournalError("METADATA_BLOCKED: head publication unconfirmed; immutable version retained; diagnostic=" + str(diagnostic))
            self._require_token()

    def _remember(self, key, observation, document):
        self._observed[key] = observation
        if key.startswith("jobs/"):
            try:
                _validate(document)
            except JournalError:
                return  # Generic control documents retain the RemoteState API.
            # Register pending receipts before dropping the active-write pin,
            # not in RemoteJobs._save's subsequent callback/release race window.
            self._observe_jobs(key, document)

    def write(self, key, value):
        started = time.monotonic()
        key, text = _key(key), _document(value)
        # Freeze caller-owned data without storing it in any instance cache.
        document = json.loads(text)
        digest = sha256(text.encode("utf-8")).hexdigest()
        with self._mutex(key), self._write_pin():
            self._require_ready()
            revision = None
            try:
                expected = self._observed.get(key, _MISSING)
                row = self._fetch(key)
                before = None if row is None else (row[0], sha256(row[1].encode("utf-8")).hexdigest())
                if expected is not _MISSING and expected != before:
                    raise JournalError("METADATA_BLOCKED: revision/hash changed since observation; never overwrite")
                revision = (0 if row is None else row[0]) + 1
                if revision >= 2**63:
                    raise JournalError("METADATA_BLOCKED: revision overflow")
                # An already-existing next version is an interrupted publication,
                # NOT an idempotent write receipt for this invocation. Fail closed
                # even if its content matches, rather than silently adopting it.
                if self._version(key, revision) is not None:
                    raise JournalError("METADATA_BLOCKED: unpublished immutable version already exists; manual reconciliation required")
                if before is not None and before[1] == digest:
                    self._require_token()
                    self._remember(key, before, document)
                    return
                head = {"version": VERSION, "identitySha": self._digest, "key": key,
                        "revision": revision, "versionResourceName": self._version_name(key, revision),
                        "contentSha": digest}
                packed = _json_bytes({"version": VERSION, "identitySha": self._digest, "key": key,
                                      "revision": revision, "document": document, "contentSha": digest})
                head_data = _json_bytes(head)
                if len(packed) > MAX_VERSION_BYTES or len(head_data) > MAX_HEAD_BYTES:
                    raise JournalError("METADATA_BLOCKED: version/head envelope exceeds metadata limit")
                self._require_token()
                try:
                    self.odps.create_resource(head["versionResourceName"], "file", fileobj=BytesIO(packed),
                                              comment=self._marker, **self._address())
                except Exception as error:
                    self._diagnose("resource_version_rpc_error", key=key, expected_revision=revision,
                                   error_type=type(error).__name__, error_message=str(error))
                confirmed = self._version(key, revision)
                if confirmed is None or confirmed[:2] != (revision, text):
                    raise JournalError("METADATA_BLOCKED: immutable creation unconfirmed/conflicting; never retry blindly")
                self._publish(key, before, head, head_data)
                self._remember(key, (revision, digest), document)
            except BaseException as error:
                self._fail_closed()
                self._diagnose("resource_control_write_error", key=key, expected_revision=revision,
                               error_type=type(error).__name__, error_message=str(error))
                if isinstance(error, JournalError):
                    raise
                raise JournalError("METADATA_BLOCKED: resource write outcome unknown; preserve root and versions, never retry blindly") from error
            finally:
                self._timings.append({"phase": "control_write", "elapsed_seconds": time.monotonic() - started})


class LocalWriterResourceJournal(ResourceJournal):
    """Keep remote receipts, with one writer per identity on the designated host."""

    def _require_token(self):
        self._context()
        if self._uncertain or self._token is None or not self._created:
            raise JournalLockError("WRITER_BLOCKED: no active local writer or earlier write is unresolved")

    def _retire_legacy_root(self, expected_sha):
        snapshot = self._resource(self._lock_name, MAX_LOCK_BYTES)
        if expected_sha is None:
            if snapshot is not None:
                raise JournalLockError("WRITER_BLOCKED: reconcile the original run before retiring its legacy lock")
            return
        if snapshot is None or sha256(snapshot[0]).hexdigest() != expected_sha:
            raise JournalLockError("WRITER_BLOCKED: the legacy lock does not match the reconciled receipt")
        self.odps.delete_resource(self._lock_name, **self._address())
        if self._resource(self._lock_name, MAX_LOCK_BYTES) is not None:
            raise JournalLockError("WRITER_BLOCKED: legacy lock retirement is unconfirmed")

    @contextmanager
    def lock(self, *, legacy_root=None):
        directory = Path.home().resolve() / '.ivmark-writers' / self._digest
        with session_lock(directory):
            self._context()
            if self._uncertain or self._token is not None:
                raise JournalLockError("WRITER_BLOCKED: reconcile unresolved writes with a new controller")
            self._retire_legacy_root(legacy_root)
            with self._write_condition:
                self._closing = False
                self._token, self._created = object(), True
            try:
                yield self
                with self._registry_mutex:
                    if self._uncertain or self._pending_journals:
                        raise JournalError("Original writes are unresolved; reconcile their submission receipts before resuming")
            finally:
                with self._write_condition:
                    self._closing = True
                    try:
                        while self._active_writes:
                            self._write_condition.wait()
                    finally:
                        self._token, self._created = None, False
