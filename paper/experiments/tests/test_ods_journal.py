# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""纯本地验证持久化边界、真实进程崩溃及 flock；不访问远端。"""
from concurrent.futures import ThreadPoolExecutor
import inspect
import os
from pathlib import Path
import stat
import subprocess
import sys
from threading import Event

import pytest

from ivmark.errors import DataGenError
from paper.experiments import journal
from paper.experiments.journal import (
    JournalError, JournalLockError, PersistentJobs,
    atomic_write, read_json, session_lock,
)


PAYLOAD = {"purpose": "baseline", "input": {"table": "测试", "batch": 1}}
ROOT = Path(__file__).resolve().parents[3]
SECRET = "access_key_secret=禁止泄露的凭据"


@pytest.fixture
def directory(tmp_path):
    return tmp_path.resolve()


class Instance:
    def __init__(self, iid="instance-1", terminated=False, successful=False):
        self.id = iid
        self.terminated = terminated
        self.successful = successful
        self.probes = []

    def is_terminated(self):
        self.probes.append("terminated")
        if isinstance(self.terminated, BaseException):
            raise self.terminated
        return self.terminated

    def is_successful(self):
        self.probes.append("successful")
        if isinstance(self.successful, BaseException):
            raise self.successful
        return self.successful


def fail(*args):
    raise RuntimeError(SECRET)


def no_call(*args):
    pytest.fail("不应调用此接口")


def run(jobs, *, key="job", payload=None, submit=None, recover=None, wait=None, reconcile=None):
    return jobs.run(key, PAYLOAD if payload is None else payload,
                    submit or (lambda request: Instance()), recover or Instance,
                    wait or (lambda instance: None), reconcile)


def history(directory, key="job"):
    return read_json(directory / "jobs.json")["jobs"][key]["attempts"]


def child_process(source, *args):
    return subprocess.run([sys.executable, "-B", "-c", source, *map(str, args)],
                          cwd=ROOT, env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"},
                          capture_output=True, text=True, timeout=15)


def test_public_interfaces():
    expected = ["self", "key", "payload", "submit", "recover", "wait", "reconcile"]
    assert list(inspect.signature(PersistentJobs.run).parameters) == expected
    assert list(inspect.signature(atomic_write).parameters) == ["path", "value"]
    assert list(inspect.signature(read_json).parameters) == ["path"]
    assert list(inspect.signature(session_lock).parameters) == ["directory", "readonly"]
    assert issubclass(JournalError, DataGenError)
    assert issubclass(JournalLockError, DataGenError)


def test_atomic_write_orders_durability_barriers(directory, monkeypatch):
    path = directory / "value.json"
    atomic_write(path, {"old": 1})
    events = []
    original_sync, original_replace = os.fsync, os.replace

    def sync(fd):
        kind = "directory" if stat.S_ISDIR(os.fstat(fd).st_mode) else "file"
        events.append(kind)
        assert read_json(path) == ({"new": "中文"} if kind == "directory" else {"old": 1})
        return original_sync(fd)

    def replace(*args, **kwargs):
        assert read_json(path) == {"old": 1}
        events.append("replace")
        return original_replace(*args, **kwargs)

    monkeypatch.setattr(os, "fsync", sync)
    monkeypatch.setattr(os, "replace", replace)
    assert atomic_write(path, {"new": "中文"}) is None
    assert events == ["file", "replace", "directory"]
    assert list(directory.iterdir()) == [path]
    assert stat.S_IMODE(path.stat().st_mode) == 0o600


@pytest.mark.parametrize("point", ["write", "file_sync", "replace", "directory_sync"])
def test_atomic_failure_never_leaves_partial_json(directory, monkeypatch, point):
    path = directory / "value.json"
    atomic_write(path, {"old": 1})
    original_sync = os.fsync

    def sync(fd):
        is_directory = stat.S_ISDIR(os.fstat(fd).st_mode)
        if (point == "file_sync" and not is_directory) or (point == "directory_sync" and is_directory):
            raise OSError(SECRET)
        return original_sync(fd)

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", sync)
        if point in ("write", "replace"):
            patch.setattr(os, point, lambda *args, **kwargs: fail())
        with pytest.raises(DataGenError) as error:
            atomic_write(path, {"new": 2})
        assert SECRET not in str(error.value)
    assert read_json(path) == ({"new": 2} if point == "directory_sync" else {"old": 1})
    assert list(directory.iterdir()) == [path]


def test_atomic_handles_short_writes(directory, monkeypatch):
    original_write = os.write
    monkeypatch.setattr(os, "write", lambda fd, data: original_write(fd, data[:max(1, len(data) // 2)]))
    path = directory / "value.json"
    atomic_write(path, {"text": "多字节内容" * 100})
    assert read_json(path) == {"text": "多字节内容" * 100}


@pytest.mark.parametrize("data", [b"", b"{", b"[]", b"null", b"1", b"{} {}", b"\xff",
                                  b'{"a":1,"a":2}', b'{"a":{"b":1,"b":2}}',
                                  b'{"a":NaN}', b'{"a":Infinity}', b'{"a":1e400}'])
def test_read_json_strictly_rejects_invalid_data(directory, data):
    path = directory / "value.json"
    path.write_bytes(data)
    with pytest.raises(DataGenError):
        read_json(path)
    assert path.read_bytes() == data


def test_missing_json_is_not_empty_state(directory):
    with pytest.raises(DataGenError):
        read_json(directory / "missing.json")
    with pytest.raises(DataGenError):
        atomic_write(directory / "missing" / "value.json", {})
    assert list(directory.iterdir()) == []


@pytest.mark.parametrize("value", [{"a": float("nan")}, {"a": float("inf")}, {1: "x"},
                                   {"a": object()}, {"a": (1, 2)}])
def test_bad_json_value_leaves_old_file(directory, value):
    path = directory / "value.json"
    atomic_write(path, {"old": 1})
    with pytest.raises(DataGenError):
        atomic_write(path, value)
    assert read_json(path) == {"old": 1}


@pytest.mark.parametrize("operation", ["read", "write", "write_recheck", "lock", "readonly_lock", "exists"])
def test_zero_link_path_stat_is_allowed_only_for_json_reads(directory, monkeypatch, operation):
    name = ".lock" if operation in ("lock", "readonly_lock") else "jobs.json"
    path = directory / name
    document = {"version": 1, "jobs": {}}
    atomic_write(path, document)
    before = path.read_bytes()
    original_stat = os.stat
    calls = []
    zero_at = 2 if operation == "write_recheck" else 1

    def unlinked_stat(name, *args, **kwargs):
        info = original_stat(name, *args, **kwargs)
        if name == path.name and kwargs.get("dir_fd") is not None:
            assert kwargs.get("follow_symlinks") is False
            calls.append(info)
            if len(calls) == zero_at:
                # 确定性模拟 macOS 路径 stat 在并发替换时返回的脱链普通文件。
                fields = list(info)
                fields[3] = 0
                return os.stat_result(fields)
        return info

    with monkeypatch.context() as patch:
        patch.setattr(os, "stat", unlinked_stat)
        if operation == "read":
            assert read_json(path) == document
        elif operation in ("write", "write_recheck"):
            with pytest.raises(JournalError):
                atomic_write(path, {"changed": True})
        elif operation in ("lock", "readonly_lock"):
            with pytest.raises(JournalLockError), session_lock(directory, readonly=operation == "readonly_lock"):
                pytest.fail("脱链路径不能用作会话锁")
        else:
            with pytest.raises(JournalError):
                PersistentJobs(directory)
    assert len(calls) == zero_at
    assert all(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 for info in calls)
    assert path.read_bytes() == before
    assert list(directory.iterdir()) == [path]


@pytest.mark.parametrize("phase", ["after_stat", "after_open"])
def test_read_json_replace_windows_return_complete_snapshots(directory, monkeypatch, phase):
    path = directory / "value.json"
    replacement = directory / "replacement.json"
    old = {"version": 1, "data": "旧快照" * 4096, "rows": list(range(128))}
    new = {"version": 2, "data": "完整新快照" * 8192, "rows": list(range(256))}
    atomic_write(path, old)
    atomic_write(replacement, new)
    old_info, new_info = path.stat(), replacement.stat()
    original_stat, original_open, original_fstat = os.stat, os.open, os.fstat
    path_stats, opened_fds, fd_stats, flags_seen, replaced = [], [], [], [], []

    def replace():
        os.replace(replacement, path)
        replaced.append(phase)

    def checked_stat(name, *args, **kwargs):
        info = original_stat(name, *args, **kwargs)
        if name == path.name and kwargs.get("dir_fd") is not None:
            path_stats.append(info)
            if phase == "after_stat":
                replace()
        return info

    def opened(name, flags, *args, **kwargs):
        fd = original_open(name, flags, *args, **kwargs)
        if name == path.name and kwargs.get("dir_fd") is not None:
            opened_fds.append(fd)
            flags_seen.append(flags)
            if phase == "after_open":
                replace()
        return fd

    def checked_fstat(fd):
        info = original_fstat(fd)
        if fd in opened_fds:
            fd_stats.append(info)
        return info

    with monkeypatch.context() as patch:
        patch.setattr(os, "stat", checked_stat)
        patch.setattr(os, "open", opened)
        patch.setattr(os, "fstat", checked_fstat)
        assert read_json(path) == (new if phase == "after_stat" else old)
    assert replaced == [phase]
    assert len(path_stats) == len(opened_fds) == len(fd_stats) == 1
    assert path_stats[0].st_ino == old_info.st_ino
    assert fd_stats[0].st_ino == (new_info.st_ino if phase == "after_stat" else old_info.st_ino)
    assert fd_stats[0].st_nlink == (1 if phase == "after_stat" else 0)
    assert flags_seen[0] & os.O_NOFOLLOW
    assert flags_seen[0] & os.O_NONBLOCK
    with pytest.raises(OSError):
        original_fstat(opened_fds[0])
    assert read_json(path) == new


@pytest.mark.parametrize("kind", ["symlink", "hardlink", "fifo", "directory"])
def test_read_json_rejects_unsafe_swap_after_path_check(directory, monkeypatch, kind):
    path = directory / "value.json"
    target = directory / "target.json"
    replacement = directory / "replacement"
    atomic_write(path, {"safe": True})
    atomic_write(target, {"unsafe": True})
    if kind == "symlink":
        replacement.symlink_to(target)
    elif kind == "hardlink":
        os.link(target, replacement)
    elif kind == "fifo":
        os.mkfifo(replacement)
    else:
        replacement.mkdir()
    original_stat, original_open, original_fstat = os.stat, os.open, os.fstat
    path_stats, flags_seen, opened_fds, fd_stats = [], [], [], []

    def checked_stat(name, *args, **kwargs):
        info = original_stat(name, *args, **kwargs)
        if name == path.name and kwargs.get("dir_fd") is not None:
            path_stats.append(info)
        return info

    def swapped_open(name, flags, *args, **kwargs):
        if name != path.name or kwargs.get("dir_fd") is None:
            return original_open(name, flags, *args, **kwargs)
        flags_seen.append(flags)
        # 即使防护标志回退，也不能让 FIFO 回归测试阻塞。
        assert flags & os.O_NOFOLLOW and flags & os.O_NONBLOCK
        path.unlink()
        os.replace(replacement, path)
        fd = original_open(name, flags, *args, **kwargs)
        opened_fds.append(fd)
        return fd

    def checked_fstat(fd):
        info = original_fstat(fd)
        if fd in opened_fds:
            fd_stats.append(info)
        return info

    with monkeypatch.context() as patch:
        patch.setattr(os, "stat", checked_stat)
        patch.setattr(os, "open", swapped_open)
        patch.setattr(os, "fstat", checked_fstat)
        with pytest.raises(JournalError):
            read_json(path)
    assert len(path_stats) == len(flags_seen) == 1
    assert stat.S_ISREG(path_stats[0].st_mode) and path_stats[0].st_nlink == 1
    assert flags_seen[0] & os.O_NOFOLLOW and flags_seen[0] & os.O_NONBLOCK
    if kind == "symlink":
        assert opened_fds == fd_stats == []
        assert path.is_symlink()
    else:
        assert len(opened_fds) == len(fd_stats) == 1
        info = fd_stats[0]
        if kind == "hardlink":
            assert stat.S_ISREG(info.st_mode) and info.st_nlink == 2
        elif kind == "fifo":
            assert stat.S_ISFIFO(info.st_mode)
        else:
            assert stat.S_ISDIR(info.st_mode)
        with pytest.raises(OSError):
            original_fstat(opened_fds[0])
    assert target.read_bytes() == b'{"unsafe":true}'


def test_cyclic_payload_rejected_before_writes(directory):
    value = {}
    value["self"] = value
    with pytest.raises(DataGenError):
        run(PersistentJobs(directory), payload=value, submit=no_call)
    assert list(directory.iterdir()) == []


@pytest.mark.parametrize("kind", ["symlink", "directory", "fifo", "hardlink"])
@pytest.mark.parametrize("name", ["jobs.json", ".lock", "value.json"])
def test_special_files_are_rejected(directory, kind, name):
    target = directory / "target"
    target.write_text("{}")
    path = directory / name
    if kind == "symlink":
        path.symlink_to(target)
    elif kind == "directory":
        path.mkdir()
    elif kind == "fifo":
        os.mkfifo(path)
    else:
        os.link(target, path)
    if name == "jobs.json":
        with pytest.raises(DataGenError):
            PersistentJobs(directory)
    elif name == ".lock":
        for readonly in (False, True):
            with pytest.raises(DataGenError), session_lock(directory, readonly=readonly):
                pytest.fail("非法锁不可获取")
    else:
        with pytest.raises(DataGenError):
            atomic_write(path, {"changed": True})
        with pytest.raises(DataGenError):
            read_json(path)
    assert target.read_text() == "{}"


@pytest.mark.parametrize("kind", ["symlink", "file", "dangling"])
def test_unsafe_directory_and_ancestors_rejected(directory, kind):
    real = directory / "real"
    real.mkdir()
    alias = directory / "alias"
    if kind == "file":
        alias.write_text("占用")
    else:
        alias.symlink_to(real if kind == "symlink" else directory / "absent", target_is_directory=True)
    for path in (alias, alias / "child"):
        with pytest.raises(DataGenError):
            PersistentJobs(path)
        with pytest.raises(DataGenError):
            with journal._directory_fd(path):
                pass
        with pytest.raises(DataGenError), session_lock(path):
            pytest.fail("非法目录不可获取锁")
        with pytest.raises(DataGenError):
            atomic_write(path / "value.json", {})
    assert list(real.iterdir()) == []


def test_parent_traversal_rejected(directory):
    with pytest.raises(DataGenError):
        PersistentJobs(directory / ".." / directory.name)


def test_lock_and_directory_creation_are_synced(directory, monkeypatch):
    events = []
    original_sync = os.fsync

    def sync(fd):
        info = os.fstat(fd)
        events.append((info.st_ino, stat.S_ISDIR(info.st_mode)))
        return original_sync(fd)

    monkeypatch.setattr(os, "fsync", sync)
    nested = directory / "one" / "two"
    with session_lock(nested):
        assert (nested / ".lock").is_file()
        for path in (directory, nested.parent, nested):
            assert (path.stat().st_ino, True) in events
        assert (nested.joinpath(".lock").stat().st_ino, False) in events
        assert events[-1] == (nested.stat().st_ino, True)
    assert list(nested.iterdir()) == [nested / ".lock"]


def test_lock_nonblocking_in_process_and_across_processes(directory):
    script = '''
import sys
from pathlib import Path
from paper.experiments.journal import session_lock, JournalLockError
try:
    with session_lock(Path(sys.argv[1]), readonly=True):
        sys.exit(9)
except JournalLockError:
    sys.exit(0)
'''
    with session_lock(directory):
        for readonly in (False, True):
            with pytest.raises(JournalLockError), session_lock(directory, readonly=readonly):
                pytest.fail("同一会话不得并发获取")
        result = child_process(script, directory)
        assert result.returncode == 0, result.stderr
    with session_lock(directory, readonly=True):
        pass
    with pytest.raises(RuntimeError), session_lock(directory):
        raise RuntimeError("协调器失败")
    with session_lock(directory):
        pass


@pytest.mark.parametrize("readonly", [False, True])
@pytest.mark.parametrize("phase", ["after_open", "after_flock"])
@pytest.mark.parametrize("keep_old", [False, True])
def test_lock_still_requires_linked_matching_inode(directory, monkeypatch, readonly, phase, keep_old):
    path = directory / ".lock"
    replacement = directory / "replacement.lock"
    with session_lock(directory):
        pass
    replacement.write_bytes(b"")
    original_open, original_flock = os.open, journal.fcntl.flock
    opened_fds, replacements, lock_calls = [], [], []

    def replace(fd):
        if keep_old:
            # 保留旧 inode 的唯一链接，单靠 nlink 检查不能发现路径已换锁。
            path.rename(directory / "old.lock")
        os.replace(replacement, path)
        replacements.append((os.fstat(fd), path.stat()))

    def opened(name, flags, *args, **kwargs):
        fd = original_open(name, flags, *args, **kwargs)
        if name == ".lock" and kwargs.get("dir_fd") is not None:
            opened_fds.append(fd)
            if phase == "after_open":
                replace(fd)
        return fd

    def flock(fd, operation):
        original_flock(fd, operation)
        lock_calls.append(operation)
        if phase == "after_flock" and operation & journal.fcntl.LOCK_EX:
            replace(fd)

    with monkeypatch.context() as patch:
        patch.setattr(os, "open", opened)
        patch.setattr(journal.fcntl, "flock", flock)
        with pytest.raises(JournalLockError), session_lock(directory, readonly=readonly):
            pytest.fail("路径与打开的锁 inode 不一致时必须拒绝")
    assert len(opened_fds) == len(replacements) == 1
    old, current = replacements[0]
    assert stat.S_ISREG(old.st_mode) and stat.S_ISREG(current.st_mode)
    assert old.st_nlink == (1 if keep_old else 0)
    assert current.st_nlink == 1
    assert (old.st_dev, old.st_ino) != (current.st_dev, current.st_ino)
    assert lock_calls == ([] if phase == "after_open" else [
        journal.fcntl.LOCK_EX | journal.fcntl.LOCK_NB, journal.fcntl.LOCK_UN])
    with pytest.raises(OSError):
        os.fstat(opened_fds[0])
    with session_lock(directory, readonly=readonly):
        pass


@pytest.mark.parametrize("missing", ["directory", "lock"])
def test_readonly_lock_requires_existing_paths(directory, missing):
    path = directory / "absent" if missing == "directory" else directory
    with pytest.raises(DataGenError), session_lock(path, readonly=True):
        pytest.fail("只读不可补建路径")
    assert list(directory.iterdir()) == []


def test_new_request_durable_before_submit_and_wait(directory):
    jobs = PersistentJobs(directory)
    assert jobs.attempts == 0
    phases = []

    def submit(request_id):
        attempt = history(directory)[-1]
        assert attempt == {"attempt": 1, "request_id": request_id,
                           "instance_id": None, "status": "SUBMITTING"}
        assert jobs.attempts == 1
        phases.append("submit")
        return Instance()

    def wait(instance):
        attempt = history(directory)[-1]
        assert attempt["instance_id"] == instance.id
        assert attempt["status"] == "WAITING"
        phases.append("wait")

    assert run(jobs, submit=submit, wait=wait) == "instance-1"
    assert phases == ["submit", "wait"]
    assert history(directory)[-1]["status"] == "DONE"
    assert jobs.attempts == 1
    assert run(PersistentJobs(directory), submit=no_call, wait=no_call, recover=no_call) == "instance-1"


def test_payload_hash_is_canonical_and_no_payload_or_secrets_stored(directory):
    payload = {"purpose": "baseline", "nested": {"secret": SECRET, "a": [1, "中文"]}}
    jobs = PersistentJobs(directory)
    run(jobs, payload=payload)
    assert SECRET not in jobs.path.read_text()
    reordered = {"nested": {"a": [1, "中文"], "secret": SECRET}, "purpose": "baseline"}
    assert run(jobs, payload=reordered, submit=no_call, wait=no_call) == "instance-1"
    assert jobs.attempts == 1


@pytest.mark.parametrize("status", ["SUBMITTING", "WAITING", "FAILED", "DONE"])
def test_payload_drift_rejected_in_every_state(directory, status):
    jobs = PersistentJobs(directory)
    if status == "SUBMITTING":
        with pytest.raises(DataGenError):
            run(jobs, submit=fail)
    elif status in ("WAITING", "FAILED"):
        with pytest.raises(DataGenError):
            run(jobs, submit=lambda req: Instance(terminated=status == "FAILED"), wait=fail)
    else:
        run(jobs)
    before = jobs.path.read_bytes()
    with pytest.raises(DataGenError, match="hash"):
        run(PersistentJobs(directory), payload={**PAYLOAD, "changed": True}, submit=no_call,
            recover=no_call, wait=no_call, reconcile=no_call)
    assert jobs.path.read_bytes() == before


def test_callback_persists_receipt_before_submit_response_parsing(directory):
    jobs = PersistentJobs(directory)
    seen = []

    def submit(request_id):
        jobs.record_instance(request_id, "instance-1")
        assert history(directory)[-1]["status"] == "WAITING"
        assert history(directory)[-1]["instance_id"] == "instance-1"
        seen.append(request_id)
        raise ValueError(SECRET)

    with pytest.raises(DataGenError) as error:
        run(jobs, submit=submit, wait=no_call)
    assert SECRET not in str(error.value)
    recovered = []
    assert run(PersistentJobs(directory), submit=no_call,
               recover=lambda iid: (recovered.append(iid) or Instance(iid))) == "instance-1"
    assert recovered == ["instance-1"]
    assert jobs.attempts == 1
    assert history(directory)[0]["request_id"] == seen[0]


@pytest.mark.parametrize("matched", [None, "id", "instance", "exception", "invalid"])
def test_unknown_receipt_requires_positive_reconciliation(directory, matched):
    jobs = PersistentJobs(directory)
    with pytest.raises(DataGenError):
        run(jobs, submit=fail)
    request_id = history(directory)[0]["request_id"]
    before = jobs.path.read_bytes()
    with pytest.raises(DataGenError, match="对账"):
        run(PersistentJobs(directory), submit=no_call, recover=no_call, wait=no_call)
    assert jobs.path.read_bytes() == before
    seen = []

    def reconcile(request):
        seen.append(request)
        if matched == "exception":
            fail()
        return {None: None, "id": "found", "instance": Instance("found"), "invalid": []}[matched]

    def recover(iid):
        assert history(directory)[0]["status"] == "WAITING"
        assert history(directory)[0]["instance_id"] == iid
        return Instance(iid)

    reopened = PersistentJobs(directory)
    if matched in ("id", "instance"):
        assert run(reopened, submit=no_call, reconcile=reconcile, recover=recover) == "found"
    else:
        with pytest.raises(DataGenError):
            run(reopened, submit=no_call, reconcile=reconcile, recover=no_call, wait=no_call)
        assert jobs.path.read_bytes() == before
    assert seen == [request_id]
    assert reopened.attempts == 1


@pytest.mark.parametrize("phase", ["SUBMITTING", "WAITING", "wait"])
def test_real_process_crash_leaves_recoverable_request(directory, phase):
    script = '''
import os, sys
from pathlib import Path
from types import SimpleNamespace
from paper.experiments.journal import PersistentJobs, session_lock
with session_lock(Path(sys.argv[1])):
    jobs = PersistentJobs(Path(sys.argv[1]))
    def submit(request):
        if sys.argv[2] == "SUBMITTING":
            os._exit(37)
        jobs.record_instance(request, "crashed-instance")
        if sys.argv[2] == "WAITING":
            os._exit(37)
        return SimpleNamespace(id="crashed-instance")
    jobs.run("job", {"purpose":"baseline","input":{"table":"测试","batch":1}},
             submit, lambda iid: None, lambda instance: os._exit(37))
'''
    result = child_process(script, directory, phase)
    assert result.returncode == 37, result.stderr
    assert history(directory)[-1]["status"] == ("SUBMITTING" if phase == "SUBMITTING" else "WAITING")
    with session_lock(directory):
        jobs = PersistentJobs(directory)
        if phase == "SUBMITTING":
            with pytest.raises(DataGenError):
                run(jobs, submit=no_call, recover=no_call, wait=no_call)
        assert run(jobs, submit=no_call, reconcile=lambda req: "crashed-instance") == "crashed-instance"
        assert jobs.attempts == 1


@pytest.mark.parametrize("terminated,successful", [
    (False, False), (RuntimeError(SECRET), False), (True, RuntimeError(SECRET)),
    (True, True), (True, None), (True, 0), (1, False),
])
@pytest.mark.parametrize("interruption", [TimeoutError, KeyboardInterrupt])
def test_ambiguous_wait_retains_id_and_recovers_without_resubmit(directory, terminated, successful, interruption):
    instance = Instance(terminated=terminated, successful=successful)

    def interrupted(_):
        raise interruption(SECRET)

    with pytest.raises(DataGenError) as error:
        run(PersistentJobs(directory), submit=lambda req: instance, wait=interrupted)
    assert SECRET not in str(error.value)
    assert history(directory)[-1]["status"] == "WAITING"
    seen = []
    assert run(PersistentJobs(directory), submit=no_call, reconcile=no_call,
               recover=lambda iid: (seen.append(iid) or Instance(iid))) == instance.id
    assert seen == [instance.id]
    assert len(history(directory)) == 1


def test_confirmed_terminal_failure_retries_with_new_request_and_keeps_history(directory):
    jobs = PersistentJobs(directory)
    failed = Instance("failed-instance", terminated=True, successful=False)
    with pytest.raises(DataGenError, match="终态失败"):
        run(jobs, submit=lambda req: failed, wait=fail)
    assert failed.probes == ["terminated", "successful"]
    original = history(directory)[0]
    assert original["status"] == "FAILED"
    retried = []

    def submit(request):
        current = history(directory)
        assert current[0] == original
        assert current[1]["attempt"] == 2
        assert current[1]["status"] == "SUBMITTING"
        assert request != original["request_id"]
        retried.append(request)
        return Instance("retry-instance")

    assert run(PersistentJobs(directory), submit=submit, recover=no_call) == "retry-instance"
    assert history(directory)[0] == original
    assert history(directory)[1]["status"] == "DONE"
    run(jobs, key="other", submit=lambda req: Instance("other-instance"))
    assert jobs.attempts == 3
    assert len(retried) == 1


def test_recover_failure_retains_waiting_and_never_marks_failed(directory):
    with pytest.raises(DataGenError):
        run(PersistentJobs(directory), wait=fail)
    before = (directory / "jobs.json").read_bytes()
    with pytest.raises(DataGenError):
        run(PersistentJobs(directory), submit=no_call, recover=fail, reconcile=no_call, wait=no_call)
    assert (directory / "jobs.json").read_bytes() == before


@pytest.mark.parametrize("mode", ["unknown", "callback", "returned", "recovered", "swallowed"])
def test_unknown_requests_and_inconsistent_ids_fail_closed(directory, mode):
    jobs = PersistentJobs(directory)
    waited = []
    if mode == "unknown":
        with pytest.raises(DataGenError, match="未知"):
            jobs.record_instance("unknown-request", "instance-1")
        assert not jobs.path.exists()
        return
    if mode == "recovered":
        with pytest.raises(DataGenError):
            run(jobs, wait=fail)
        with pytest.raises(DataGenError):
            run(PersistentJobs(directory), submit=no_call, recover=lambda iid: Instance("wrong"),
                wait=lambda instance: waited.append(instance))
    else:
        def submit(request):
            jobs.record_instance(request, "instance-1")
            if mode == "callback":
                jobs.record_instance(request, "wrong")
            if mode == "swallowed":
                try:
                    jobs.record_instance(request, "wrong")
                except DataGenError:
                    pass
            return Instance("wrong" if mode == "returned" else "instance-1")

        with pytest.raises(DataGenError):
            run(jobs, submit=submit, wait=lambda instance: waited.append(instance))
    assert waited == []
    assert history(directory)[0]["instance_id"] == "instance-1"
    assert history(directory)[0]["status"] == "WAITING"


def test_same_receipt_is_idempotent_and_late_callback_keeps_old_attempt(directory, monkeypatch):
    jobs = PersistentJobs(directory)
    with pytest.raises(DataGenError):
        run(jobs, submit=lambda req: Instance("failed", terminated=True), wait=fail)
    old = history(directory)[0]
    run(jobs, submit=lambda req: Instance("done"))
    current = history(directory)[1]
    before = jobs.path.read_bytes()
    monkeypatch.setattr(journal, "atomic_write", no_call)
    jobs.record_instance(old["request_id"], old["instance_id"])
    jobs.record_instance(current["request_id"], current["instance_id"])
    assert jobs.path.read_bytes() == before


@pytest.mark.parametrize("boundary", ["SUBMITTING", "WAITING", "DONE", "FAILED"])
def test_persistence_failure_stops_before_next_side_effect(directory, monkeypatch, boundary):
    jobs = PersistentJobs(directory)
    original = journal.atomic_write
    submitted, waited = [], []

    def write(path, value):
        if value["jobs"]["job"]["attempts"][-1]["status"] == boundary:
            raise OSError(SECRET)
        original(path, value)

    def submit(request):
        submitted.append(request)
        return Instance(terminated=boundary == "FAILED")

    def wait(instance):
        waited.append(instance.id)
        if boundary == "FAILED":
            fail()

    monkeypatch.setattr(journal, "atomic_write", write)
    with pytest.raises(DataGenError):
        run(jobs, submit=submit, wait=wait)
    assert len(submitted) == (0 if boundary == "SUBMITTING" else 1)
    assert len(waited) == (1 if boundary in ("DONE", "FAILED") else 0)
    with pytest.raises(DataGenError):
        run(jobs, submit=no_call, recover=no_call, wait=no_call)
    if boundary != "SUBMITTING":
        assert history(directory)[0]["status"] == ("SUBMITTING" if boundary == "WAITING" else "WAITING")


def test_directory_sync_failure_after_replace_never_resubmits(directory, monkeypatch):
    jobs = PersistentJobs(directory)
    original_sync = os.fsync
    submitted = []

    def sync(fd):
        if stat.S_ISDIR(os.fstat(fd).st_mode):
            raise OSError(SECRET)
        return original_sync(fd)

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", sync)
        with pytest.raises(DataGenError):
            run(jobs, submit=lambda request: submitted.append(request))
    assert submitted == []
    assert history(directory)[0]["status"] == "SUBMITTING"
    with pytest.raises(DataGenError):
        run(jobs, submit=no_call)
    with pytest.raises(DataGenError, match="对账"):
        run(PersistentJobs(directory), submit=no_call)


def test_swallowed_callback_write_failure_still_blocks_wait(directory, monkeypatch):
    jobs = PersistentJobs(directory)
    original_write = journal.atomic_write
    waited = []

    def write(path, value):
        if value["jobs"]["job"]["attempts"][-1]["status"] == "WAITING":
            raise OSError(SECRET)
        return original_write(path, value)

    def submit(request):
        try:
            jobs.record_instance(request, "instance-1")
        except DataGenError:
            pass
        return Instance()

    monkeypatch.setattr(journal, "atomic_write", write)
    with pytest.raises(DataGenError):
        run(jobs, submit=submit, wait=lambda instance: waited.append(instance.id))
    assert waited == []
    assert history(directory)[0]["status"] == "SUBMITTING"


def test_same_instance_cannot_be_assigned_to_different_requests(directory):
    jobs = PersistentJobs(directory)
    run(jobs)
    waited = []
    with pytest.raises(DataGenError):
        run(jobs, key="different-job", wait=lambda instance: waited.append(instance.id))
    assert waited == []
    assert history(directory)[0]["status"] == "DONE"
    assert history(directory, "different-job")[0]["status"] == "SUBMITTING"


def test_atomic_concurrent_readers_only_see_complete_versions(directory):
    path = directory / "value.json"
    atomic_write(path, {"version": 0, "data": "0" * 1024})
    ready = Event()
    done = Event()

    def reader():
        ready.set()
        seen = 0
        while not done.is_set():
            document = read_json(path)
            assert document["data"] == str(document["version"]) * 1024
            seen += 1
        return seen

    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(reader)
        try:
            assert ready.wait(5)
            for version in range(1, 30):
                atomic_write(path, {"version": version, "data": str(version) * 1024})
        finally:
            done.set()
        assert future.result(timeout=5) > 0


def test_missing_previously_loaded_journal_fails_closed(directory):
    jobs = PersistentJobs(directory)
    run(jobs)
    jobs.path.unlink()
    with pytest.raises(DataGenError):
        run(jobs, submit=no_call)
    assert not jobs.path.exists()


@pytest.mark.parametrize("damage", ["version", "hash", "state", "id", "request", "attempt", "history", "extra"])
def test_malformed_history_is_never_reset_or_overwritten(directory, damage):
    jobs = PersistentJobs(directory)
    run(jobs)
    document = read_json(jobs.path)
    job = document["jobs"]["job"]
    attempt = job["attempts"][0]
    if damage == "version":
        document["version"] = True
    elif damage == "hash":
        job["payload_hash"] = "bad"
    elif damage == "state":
        attempt["status"] = "UNKNOWN"
    elif damage == "id":
        attempt["instance_id"] = None
    elif damage == "request":
        attempt["request_id"] = ""
    elif damage == "attempt":
        attempt["attempt"] = 2
    elif damage == "history":
        job["attempts"].append(dict(attempt, attempt=2, request_id="different"))
    else:
        job["unexpected"] = True
    atomic_write(jobs.path, document)
    before = jobs.path.read_bytes()
    with pytest.raises(DataGenError):
        PersistentJobs(directory)
    assert jobs.path.read_bytes() == before


def test_callback_from_another_thread_and_nonblocking_run_guard(directory):
    jobs = PersistentJobs(directory)
    entered, release = Event(), Event()

    def submit(request):
        jobs.record_instance(request, "instance-1")
        entered.set()
        assert release.wait(5)
        return Instance()

    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(run, jobs, submit=submit)
        try:
            assert entered.wait(5)
            assert jobs.attempts == 1
            with pytest.raises(JournalLockError):
                run(jobs, submit=no_call)
        finally:
            release.set()
        assert future.result(timeout=5) == "instance-1"


def test_cross_thread_receipt_callback_does_not_deadlock(directory):
    jobs = PersistentJobs(directory)

    def submit(request):
        with ThreadPoolExecutor(max_workers=1) as pool:
            pool.submit(jobs.record_instance, request, "instance-1").result(timeout=5)
        return Instance()

    assert run(jobs, submit=submit) == "instance-1"
