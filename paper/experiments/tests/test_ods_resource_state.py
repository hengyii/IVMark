# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""In-memory resource RPC tests only: no credentials, network or local state."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from copy import deepcopy
from hashlib import sha256
from io import BytesIO
import inspect
import json
import os
from pathlib import Path
import re
from threading import Barrier, Event, Lock
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from odps.errors import NoSuchObject

from paper.experiments import journal
resource_state = journal
remote_state = SimpleNamespace(VERSION="ods-remote-state-v1", MAX_KEY_BYTES=journal.MAX_KEY_BYTES, MAX_DOCUMENT_BYTES=journal.MAX_DOCUMENT_BYTES)
from paper.experiments.journal import JournalError, JournalLockError, PersistentJobs, _json_bytes
from paper.experiments.journal import RemoteJobs, _ResourceLease as RemoteState
from paper.experiments.journal import ResourceJournal as ResourceState, VERSION

PAYLOAD = {"seed": 43, "private": "payload-not-in-journal"}


def forbidden(*args, **kwargs):
    pytest.fail("unexpected filesystem, SQL or business submission")


def lost(*args, **kwargs):
    raise TimeoutError("private-transport-error")


class Table:
    def __init__(self, statement):
        self.comment = re.search(r"COMMENT '([^']+)'", statement)[1]
        self.table_schema = SimpleNamespace(columns=[
            SimpleNamespace(name=name, type=kind, nullable=False)
            for name, kind in (("entry_key", "STRING"), ("revision", "BIGINT"), ("document", "STRING"))
        ], partitions=[])
        self.primary_key = ["entry_key"]
        self.is_transactional = True
        self.is_virtual_view = self.is_materialized_view = False
        self.lifecycle = -1
        self.reloads = 0

    def reload(self):
        self.reloads += 1

    def reload_extend_info(self):
        pass


class Server:
    def __init__(self):
        self.tables, self.resources = {}, {}
        self.mutex = Lock()
        self.events, self.sql, self.listed_prefixes = [], [], []
        self.modes, self.hooks, self.unreadable = {}, {}, set()
        self.active_updates = 0
        self.max_updates = 0
        self.active_reads, self.max_reads = {}, {}

    def event(self, op, name):
        with self.mutex:
            self.events.append((op, name))
        hook = self.hooks.get((op, name))
        if hook:
            hook()

    def apply(self, op, name, data, comment=None):
        self.event(op, name)
        mode = self.modes.pop((op, name), None)
        if mode == "unknown":
            lost()
        with self.mutex:
            if op == "create":
                if name in self.resources:
                    raise RuntimeError("resource exists: atomic POST rejects replacement")
                self.resources[name] = {"data": data, "comment": comment, "type": "FILE"}
            else:
                self.resources[name]["data"] = data
            if mode == "corrupt":
                self.resources[name]["data"] = b'{"bad":true}'
        if mode == "committed_unreadable":
            self.unreadable.add(name)
        if mode in ("committed_error", "committed_unreadable"):
            lost()
        if mode == "committed_interrupt":
            raise KeyboardInterrupt


class Stream(BytesIO):
    def __init__(self, server, name, data):
        super().__init__(data)
        self.server, self.name = server, name

    def __enter__(self):
        with self.server.mutex:
            active = self.server.active_reads.get(self.name, 0) + 1
            self.server.active_reads[self.name] = active
            self.server.max_reads[self.name] = max(active, self.server.max_reads.get(self.name, 0))
        return super().__enter__()

    def __exit__(self, *args):
        with self.server.mutex:
            self.server.active_reads[self.name] -= 1
        return super().__exit__(*args)


class Resource:
    def __init__(self, odps, name):
        self.odps, self.name, self.parent = odps, name, odps
        self.size = None

    def reload(self):
        server = self.odps.server
        server.event("reload", self.name)
        if self.name in server.unreadable:
            lost()
        with server.mutex:
            if self.name not in server.resources:
                raise NoSuchObject("missing resource")
            record = server.resources[self.name]
            self.type, self.comment, self.size = record["type"], record["comment"], len(record["data"])

    def open(self, mode, *, stream):
        assert mode == "rb" and stream is True
        server = self.odps.server
        server.event("open", self.name)
        if self.name in server.unreadable:
            lost()
        with server.mutex:
            data = server.resources[self.name]["data"]
        return Stream(server, self.name, data)

    def update(self, file_obj, temp=None):
        assert isinstance(file_obj, BytesIO) and temp is None
        server = self.odps.server
        with server.mutex:
            server.active_updates += 1
            server.max_updates = max(server.active_updates, server.max_updates)
        try:
            server.apply("update", self.name, file_obj.read())
        finally:
            with server.mutex:
                server.active_updates -= 1


class FakeSDK:
    def __init__(self, server):
        self.server = server
        self.project, self.schema, self.endpoint = "project", "schema", "https://odps.example.test/api"
        # Match SDK caching: two get_resource calls on one client return one model.
        self.models = {}
        self.models_mutex = Lock()

    def address(self, project, schema):
        assert project == self.project and schema == self.schema

    def run_sql(self, statement, *, project, default_schema, hints, priority, on_instance_create=None):
        self.address(project, default_schema)
        assert priority == 1
        assert statement.startswith("-- " + VERSION + ":")
        text = statement.split("\n", 1)[1]
        assert text.startswith("CREATE TABLE "), "per-document control SQL is forbidden"
        self.server.sql.append(statement)

        def wait_for_success(timeout):
            assert timeout == 37
            name = re.search(r"CREATE TABLE `(\w+)`", text)[1]
            if name in self.server.tables:
                raise RuntimeError("existing table")
            self.server.tables[name] = Table(text)

        if on_instance_create is not None:
            on_instance_create("namespace-ddl")
        return SimpleNamespace(id="namespace-ddl", wait_for_success=wait_for_success)

    def exist_table(self, name, *, project, schema):
        self.address(project, schema)
        return name in self.server.tables

    def get_table(self, name, *, project, schema):
        self.address(project, schema)
        return self.server.tables[name]

    def get_resource(self, name, *, project, schema):
        self.address(project, schema)
        self.server.event("get", name)
        with self.models_mutex:
            return self.models.setdefault(name, Resource(self, name))

    def read_resource(self, resource, *, offset, read_size):
        assert resource.odps is self and offset == 0 and 0 < read_size <= resource_state.MAX_VERSION_BYTES + 1
        self.server.event("open", resource.name)
        if resource.name in self.server.unreadable:
            lost()
        with self.server.mutex:
            data = self.server.resources[resource.name]["data"]
        stream = Stream(self.server, resource.name, data[:read_size])
        stream.is_eof = len(data) <= read_size
        return stream

    def create_resource(self, name, kind, *, fileobj, comment, project, schema):
        self.address(project, schema)
        assert kind == "file" and isinstance(fileobj, BytesIO) and len(name) <= 128
        self.server.apply("create", name, fileobj.read(), comment)
        return self.get_resource(name, project=project, schema=schema)

    def list_resources(self, project=None, prefix=None, owner=None, schema=None):
        self.address(project, schema)
        assert prefix is not None and "_head_" in prefix and owner is None
        self.server.listed_prefixes.append(prefix)
        with self.server.mutex:
            names = sorted(name for name in self.server.resources if name.startswith(prefix))
        for name in names:
            yield self.get_resource(name, project=project, schema=schema)

    def delete_resource(self, name, *, project, schema):
        self.address(project, schema)
        assert name.startswith("paper_state_lock_"), "documents/versions must never be deleted"
        with self.server.mutex:
            assert self.server.active_updates == 0, "root deleted during an active PUT"
        self.server.event("delete", name)
        mode = self.server.modes.pop(("delete", name), None)
        if mode == "unknown":
            lost()
        with self.server.mutex:
            del self.server.resources[name]


def new_state(server, table="resource_control_state"):
    return ResourceState(SimpleNamespace(odps=FakeSDK(server), default_hints={}, _sql_timeout=37), table)


def test_local_writer_excludes_same_namespace_without_remote_lock(tmp_path, monkeypatch):
    monkeypatch.setattr(Path, 'home', lambda: tmp_path.resolve())
    server = Server()
    def local():
        return journal.LocalWriterResourceJournal(
            SimpleNamespace(odps=FakeSDK(server), default_hints={}, _sql_timeout=37), 'resource_control_state')

    first, second = local(), local()
    with first.lock():
        first.initialize()
        with pytest.raises(JournalLockError):
            with second.lock():
                pytest.fail('A second writer entered the same namespace')
        first.write('paper/binding', {'plan': 'retained'})
    failure = RuntimeError('original environment fault')
    with pytest.raises(RuntimeError) as raised:
        with first.lock():
            first._fail_closed()
            with pytest.raises(JournalLockError):
                first.write('paper/other', {'unsafe': True})
            raise failure
    assert raised.value is failure
    with second.lock():
        second.attach()
        assert second.read('paper/binding') == {'plan': 'retained'}
    assert not any(name == first._lock_name and op in ('create', 'update', 'delete') for op, name in server.events)


def test_local_writer_retires_only_exact_legacy_lock(tmp_path, monkeypatch):
    monkeypatch.setattr(Path, 'home', lambda: tmp_path.resolve())
    server = Server()
    store = journal.LocalWriterResourceJournal(
        SimpleNamespace(odps=FakeSDK(server), default_hints={}, _sql_timeout=37), 'resource_control_state')
    install(server, store._lock_name, {'legacy': 'root'}, store._marker)
    expected = sha256(server.resources[store._lock_name]['data']).hexdigest()
    for approval in (None, '0' * 64):
        with pytest.raises(JournalLockError):
            with store.lock(legacy_root=approval):
                pytest.fail('Unreconciled legacy lock admitted a writer')
        assert store._lock_name in server.resources
    with store.lock(legacy_root=expected):
        assert store._lock_name not in server.resources
        store.initialize()
        store.write('paper/binding', {'unchanged': True})
    assert store._lock_name not in server.resources


@pytest.fixture
def state():
    server = Server()
    store = new_state(server)
    store.initialize()
    # Every subsequent operation must use resource RPCs, not table SQL / metadata.
    store.odps.run_sql = forbidden
    store.odps.get_table = forbidden
    return store, server


def raw(server, name):
    return json.loads(server.resources[name]["data"])


def install(server, name, value, marker, *, kind="FILE"):
    server.resources[name] = {"data": _json_bytes(value), "comment": marker, "type": kind}


def head(store, key, revision, value):
    return {"version": VERSION, "identitySha": store._digest, "key": key, "revision": revision,
            "versionResourceName": store._version_name(key, revision),
            "contentSha": sha256(_json_bytes(value)).hexdigest()}


def install_version(store, server, key, revision, value):
    envelope = head(store, key, revision, value)
    envelope.pop("versionResourceName")
    envelope["document"] = value
    install(server, store._version_name(key, revision), envelope, store._marker)


def counts(server, op):
    return sum(event == op for event, _ in server.events)


class Instance:
    def __init__(self, iid="business-1", failed=False):
        self.id, self.failed = iid, failed

    def is_terminated(self):
        return self.failed

    def is_successful(self):
        return not self.failed


def run(jobs, *, submit=None, recover=None, wait=None, reconcile=None, payload=None):
    return jobs.run("job", PAYLOAD if payload is None else payload,
                    submit or (lambda request: Instance()), recover or Instance,
                    wait or (lambda instance: None), reconcile)


@contextmanager
def retained(store, server, match=None):
    with pytest.raises(JournalLockError, match="retained|preserve"), store.lock():
        with pytest.raises(JournalError, match=match):
            yield
    assert store.uncertain and store._lock_name in server.resources
    before = list(server.events)
    with pytest.raises(JournalLockError):
        store.write("new-sql-boundary", {})
    assert server.events == before


def test_api_identity_and_no_document_cache(state):
    store, server = state
    assert isinstance(store, RemoteState)
    assert list(inspect.signature(ResourceState).parameters) == ["client", "table"]
    assert store.identity() == {"project": "project", "schema": "schema",
                                "endpoint": "https://odps.example.test/api", "table": "resource_control_state"}
    assert store._digest == sha256(_json_bytes(store.identity())).hexdigest()
    assert store._marker != remote_state.VERSION + ":" + store._digest
    assert inspect.getattr_static(ResourceState, "jobs") is inspect.getattr_static(RemoteState, "jobs")
    assert inspect.getattr_static(ResourceState, "attach") is inspect.getattr_static(RemoteState, "attach")
    assert inspect.getattr_static(ResourceState, "_initialize") is inspect.getattr_static(RemoteState, "_initialize")
    with store.lock():
        store.write("key", {"nested": {"x": 1}})
    doc = store.read("key")
    doc["nested"]["x"] = 2
    assert store.read("key") == {"nested": {"x": 1}}
    assert store._observed["key"] == (1, sha256(_json_bytes({"nested": {"x": 1}})).hexdigest())
    assert all(item is None or (type(item) is tuple and len(item) == 2) for item in store._observed.values())
    assert len(server.sql) == 1


def test_initialize_once_attach_and_incompatible_sql_marker(state):
    store, server = state
    reopened = new_state(server)
    reopened.attach()
    reopened.odps.run_sql = forbidden
    reopened.initialize()
    assert len(server.sql) == 1
    assert "IF NOT EXISTS" not in server.sql[0] and "LIFECYCLE" not in server.sql[0].upper()
    old = RemoteState(new_state(server).client, "resource_control_state")
    old._marker = remote_state.VERSION + ":" + old._digest
    with pytest.raises(JournalError, match="OWNERSHIP_BLOCKED"):
        old.attach()
    table = server.tables[store._table]
    table.comment = remote_state.VERSION + ":" + store._digest
    with pytest.raises(JournalError, match="OWNERSHIP_BLOCKED"):
        new_state(server).attach()
    assert len(server.sql) == 1


@pytest.mark.parametrize("damage", ["owner", "columns", "partitions", "pk", "transactional", "view", "lifecycle"])
def test_parent_namespace_validation_is_retained(state, damage):
    store, server = state
    table = server.tables[store._table]
    if damage == "owner":
        table.comment = "unknown"
    elif damage == "columns":
        table.table_schema.columns[1].type = "STRING"
    elif damage == "partitions":
        table.table_schema.partitions = ["p"]
    elif damage == "pk":
        table.primary_key = []
    elif damage == "transactional":
        table.is_transactional = False
    elif damage == "view":
        table.is_virtual_view = True
    else:
        table.lifecycle = 7
    with pytest.raises(JournalError):
        new_state(server).initialize()
    assert len(server.sql) == 1 and store._lock_name not in server.resources


def test_documents_reopen_publish_heads_and_never_delete_versions(state):
    store, server = state
    assert store.read("missing", {"default": True}) == {"default": True}
    assert not store.exists("missing")
    with store.lock():
        store.write("config/a_b", {"text": "中文'\\\n;", "seed": 43})
        store.write("config/axb", {})
        store.write("other", {})
        store.write("config/a_b", {"seed": 44})
    reopened = new_state(server)
    reopened.attach()
    reopened.odps.run_sql = forbidden
    assert reopened.read("config/a_b") == {"seed": 44}
    assert reopened.list_keys("config/a_") == ["config/a_b"]
    assert reopened.list_keys("config/") == ["config/a_b", "config/axb"]
    assert reopened.list_keys("") == ["config/a_b", "config/axb", "other"]
    assert raw(server, store._head_name("config/a_b"))["revision"] == 2
    assert store._version_name("config/a_b", 1) in server.resources
    assert len(store._version_name("config/a_b", 2**63 - 1)) == 124
    assert len(store._version_name("config/a_b", 2**63 - 1)) <= 128
    assert all(len(name) <= 128 for name in server.resources)
    assert all(name == store._lock_name for op, name in server.events if op == "delete")
    assert len(server.sql) == 1


def test_list_only_this_identity_heads_and_small_metadata(state):
    store, server = state
    other = new_state(server, "other_resource_namespace")
    other.initialize()
    with other.lock():
        other.write("other/key", {})
    with store.lock():
        store.write("jobs/a", {})
        store.write("config/b", {})
        store.write("config/b", {"x": 1})
    start = len(server.events)
    assert store.list_keys("jobs/") == ["jobs/a"]
    assert server.listed_prefixes == [store._head_prefix]
    opened = [name for op, name in server.events[start:] if op == "open"]
    assert len(opened) == 2 and all(name.startswith(store._head_prefix) for name in opened)


def test_list_is_bounded_even_when_logical_prefix_matches_none(state, monkeypatch):
    store, _ = state
    with store.lock():
        for key in ("a", "b", "c"):
            store.write(key, {})
    monkeypatch.setattr(resource_state, "MAX_KEYS", 2)
    with pytest.raises(JournalError):
        store.list_keys("no-match/")
    assert store.uncertain


def test_identical_write_validates_token_and_previous_hash_but_skips_publication(state):
    store, server = state
    with store.lock():
        store.write("same", {"b": 2, "a": 1})
        before = counts(server, "create"), counts(server, "update")
        store.write("same", {"a": 1, "b": 2})
        assert (counts(server, "create"), counts(server, "update")) == before
        assert raw(server, store._head_name("same"))["revision"] == 1
        assert store._observed["same"][0] == 1


@pytest.mark.parametrize("change", ["revision", "same_revision_sha", "missing", "observed_absence"])
def test_observed_revision_and_known_sha_prevent_overwrite(state, change):
    store, server = state
    if change != "observed_absence":
        with store.lock():
            store.write("key", {"a": 1})
        store.read("key")
    else:
        assert store.read("key") is None
    revision = 2 if change == "revision" else 1
    if change == "missing":
        server.resources.pop(store._head_name("key"))
    else:
        install_version(store, server, "key", revision, {"external": True})
        install(server, store._head_name("key"), head(store, "key", revision, {"external": True}), store._marker)
    with retained(store, server, "revision/hash|missing head"):
        store.write("key", {"new": True})
    assert not any(op == "update" for op, _ in server.events)


@pytest.mark.parametrize("damage", ["missing_head", "missing_version", "sha", "identity", "full_key", "type", "owner", "revision_bool", "version", "pointer", "extra"])
def test_published_corruption_is_never_missing_or_overwritten(state, damage):
    store, server = state
    with store.lock():
        store.write("key", {"a": 1})
    name = store._head_name("key")
    if damage == "missing_head":
        server.resources.pop(name)
    elif damage == "missing_version":
        server.resources.pop(store._version_name("key", 1))
    elif damage in ("owner", "type"):
        server.resources[name]["comment" if damage == "owner" else "type"] = "unknown"
    else:
        value = raw(server, name)
        field, replacement = {
            "sha": ("contentSha", "0" * 64), "identity": ("identitySha", "0" * 64),
            "full_key": ("key", "different-full-key"), "revision_bool": ("revision", True),
            "version": ("version", remote_state.VERSION), "pointer": ("versionResourceName", "foreign"),
            "extra": ("unknown", 1),
        }[damage]
        value[field] = replacement
        install(server, name, value, store._marker)
    reopened = new_state(server)
    reopened.attach()
    with pytest.raises(JournalError):
        reopened.read("key", {})
    assert reopened.uncertain
    with pytest.raises(JournalLockError), reopened.lock():
        forbidden()


@pytest.mark.parametrize("data", [b'{"a":1,"a":2}', b'{"a":NaN}', b'{"a":1e999}', b'[]', b'{', b'\xff', b'{"a": 1}'])
def test_strict_bounded_resource_json(state, data):
    store, server = state
    server.resources[store._head_name("key")] = {"data": data, "comment": store._marker, "type": "FILE"}
    with pytest.raises(JournalError):
        store.read("key", {})
    assert store.uncertain


@pytest.mark.parametrize("kind", ["head", "version"])
def test_oversized_resource_is_not_streamed(state, kind):
    store, server = state
    with store.lock():
        store.write("key", {})
    name = store._head_name("key") if kind == "head" else store._version_name("key", 1)
    limit = resource_state.MAX_HEAD_BYTES if kind == "head" else resource_state.MAX_VERSION_BYTES
    server.resources[name]["data"] = b"x" * (limit + 1)
    start = len(server.events)
    with pytest.raises(JournalError):
        store.read("key")
    assert ("open", name) not in server.events[start:]


def test_maximum_document_and_key_fit_bounded_envelopes(state):
    store, server = state
    key = "k" * remote_state.MAX_KEY_BYTES
    value = {"x": "x" * (remote_state.MAX_DOCUMENT_BYTES - len(_json_bytes({"x": ""})))}
    with store.lock():
        store.write(key, value)
    assert store.read(key) == value
    assert len(server.resources[store._version_name(key, 1)]["data"]) <= resource_state.MAX_VERSION_BYTES
    assert len(server.resources[store._head_name(key)]["data"]) <= resource_state.MAX_HEAD_BYTES


def test_invalid_inputs_cannot_start_rpc_or_poison_valid_lease(state):
    store, server = state
    cycle = {}
    cycle["cycle"] = cycle
    with store.lock():
        start = len(server.events)
        for value in ([], {1: "bad"}, {"nan": float("nan")}, cycle, {"x": "x" * remote_state.MAX_DOCUMENT_BYTES}):
            with pytest.raises(JournalError):
                store.write("key", value)
        for key in ("", " white ", "k" * (remote_state.MAX_KEY_BYTES + 1)):
            with pytest.raises(JournalError):
                store.write(key, {})
        assert len(server.events) == start and not store.uncertain


@pytest.mark.parametrize("phase", ["version", "head_create", "head_update"])
@pytest.mark.parametrize("mode", ["committed_error"])
def test_lost_response_committed_can_be_confirmed_without_retry(state, phase, mode):
    store, server = state
    key = "key"
    if phase == "head_update":
        with store.lock():
            store.write(key, {"a": 1})
    revision = 2 if phase == "head_update" else 1
    op = "update" if phase == "head_update" else "create"
    name = store._version_name(key, revision) if phase == "version" else store._head_name(key)
    server.modes[(op, name)] = mode
    start = len(server.events)
    with store.lock():
        store.write(key, {"a": revision})
    assert server.events[start:].count((op, name)) == 1
    assert store.read(key) == {"a": revision}
    assert not store.uncertain and store._lock_name not in server.resources


@pytest.mark.parametrize("phase", ["version", "head_create", "head_update"])
def test_interrupted_job_persistence_never_submits_business_sql(state, phase):
    store, server = state
    key = "jobs/interrupted"
    if phase == "head_update":
        with store.lock():
            store.write(key, {"version": 1, "jobs": {}})
    revision = 2 if phase == "head_update" else 1
    op = "update" if phase == "head_update" else "create"
    name = store._version_name(key, revision) if phase == "version" else store._head_name(key)
    server.modes[(op, name)] = "committed_interrupt"
    start = len(server.events)
    with retained(store, server, "persistence failed"):
        run(store.jobs("interrupted"), submit=forbidden)
    assert server.events[start:].count((op, name)) == 1
    assert store._version_name(key, revision) in server.resources
    if phase == "version":
        assert store._head_name(key) not in server.resources
    else:
        assert raw(server, store._head_name(key))["revision"] == revision
        assert raw(server, store._version_name(key, revision))["document"]["jobs"]["job"]["attempts"][0]["status"] == "SUBMITTING"


@pytest.mark.parametrize("phase", ["version", "head_create", "head_update"])
@pytest.mark.parametrize("mode", ["unknown", "committed_unreadable", "corrupt"])
def test_unknown_creation_read_or_put_retains_root_and_never_retries(state, phase, mode):
    store, server = state
    if phase == "head_update":
        with store.lock():
            store.write("key", {"a": 1})
    revision = 2 if phase == "head_update" else 1
    op = "update" if phase == "head_update" else "create"
    name = store._version_name("key", revision) if phase == "version" else store._head_name("key")
    server.modes[(op, name)] = mode
    start = len(server.events)
    with retained(store, server):
        store.write("key", {"a": revision})
    assert server.events[start:].count((op, name)) == 1
    assert "private-transport-error" not in str(store._observed)
    if phase != "version":
        assert store._version_name("key", revision) in server.resources


@pytest.mark.parametrize("same", [True, False])
def test_preexisting_orphan_next_revision_cannot_be_adopted_even_identically(state, same):
    store, server = state
    with store.lock():
        store.write("key", {"published": 1})
    install_version(store, server, "key", 2, {"new": 2} if same else {"foreign": True})
    reopened = new_state(server)
    reopened.attach()
    assert reopened.read("key") == {"published": 1}, "read the head, not maximum revision"
    start = len(server.events)
    with retained(reopened, server, "unpublished immutable version"):
        reopened.write("key", {"new": 2})
    assert not any(op in ("create", "update") and name.startswith(store._resource_prefix) for op, name in server.events[start:])
    assert raw(server, store._head_name("key"))["revision"] == 1


def test_orphan_first_revision_and_lost_head_fail_closed_on_new_client(state):
    store, server = state
    install_version(store, server, "key", 1, {"unpublished": True})
    reopened = new_state(server)
    reopened.attach()
    with pytest.raises(JournalError):
        reopened.read("key", {})
    assert reopened.uncertain and store._head_name("key") not in server.resources


def test_immutable_create_conflict_after_absence_probe_is_not_overwritten(state):
    store, server = state
    name = store._version_name("key", 1)

    def conflict():
        install_version(store, server, "key", 1, {"external": True})

    server.hooks[("create", name)] = conflict
    with retained(store, server, "immutable creation unconfirmed/conflicting"):
        store.write("key", {"own": True})
    assert raw(server, name)["document"] == {"external": True}
    assert store._head_name("key") not in server.resources


def test_unknown_head_owner_between_version_create_and_publication_never_put(state):
    store, server = state
    with store.lock():
        store.write("key", {"a": 1})
    server.hooks[("create", store._version_name("key", 2))] = lambda: server.resources[store._head_name("key")].update(comment="foreign-owner")
    with retained(store, server, "OWNERSHIP_BLOCKED"):
        store.write("key", {"a": 2})
    assert counts(server, "update") == 0
    assert store._version_name("key", 2) in server.resources


@pytest.mark.parametrize("when", ["before_write", "before_publish", "before_release"])
def test_root_token_loss_retains_lock_and_blocks_writes(state, when):
    store, server = state
    with pytest.raises(JournalLockError), store.lock():
        if when == "before_publish":
            server.hooks[("create", store._version_name("key", 1))] = lambda: server.resources[store._lock_name].update(data=b"foreign-token")
        else:
            server.resources[store._lock_name]["data"] = b"foreign-token"
        if when != "before_release":
            with pytest.raises(JournalLockError):
                store.write("key", {})
    assert store.uncertain and server.resources[store._lock_name]["data"] == b"foreign-token"
    assert store._head_name("key") not in server.resources


def test_two_clients_exclusion_is_atomic_create_not_invented_cas(state):
    first, server = state
    second = new_state(server)
    second.attach()
    with first.lock():
        token = server.resources[first._lock_name]["data"]
        with pytest.raises(JournalLockError), second.lock():
            forbidden()
        assert not second.uncertain and server.resources[first._lock_name]["data"] == token
        first.write("key", {})
    with second.lock():
        second.write("key", {"a": 2})
    assert counts(server, "update") == 1
    assert first._lock_name == second._lock_name
    assert first._lock_name not in server.resources


@pytest.mark.parametrize("mode", ["committed_error", "committed_unreadable"])
def test_parent_root_create_lost_response_requires_exact_token(state, mode):
    store, server = state
    server.modes[("create", store._lock_name)] = mode
    if mode == "committed_error":
        with store.lock():
            store.write("key", {})
        assert not store.uncertain
    else:
        with pytest.raises(JournalLockError), store.lock():
            forbidden()
        assert store.uncertain and store._lock_name in server.resources


def test_old_namespace_lock_and_unknown_owner_are_not_claimed_or_deleted(state):
    store, server = state
    install(server, store._lock_name, {"writer_token": "old"}, remote_state.VERSION + ":" + store._digest)
    snapshot = deepcopy(server.resources[store._lock_name])
    with pytest.raises(JournalLockError), new_state(server).lock():
        forbidden()
    assert server.resources[store._lock_name] == snapshot


@pytest.mark.parametrize("field", ["project", "schema", "endpoint", "odps"])
def test_exact_identity_drift_blocks_resource_operations(state, field):
    store, server = state
    if field == "odps":
        store.client.odps = FakeSDK(server)
    else:
        setattr(store.odps, field, "changed")
    for operation in (store.identity, lambda: store.read("key"), lambda: store.write("key", {}), lambda: store.list_keys("")):
        with pytest.raises(JournalError):
            operation()


def test_endpoint_not_normalized_and_schema_none_preserved():
    server = Server()
    first = new_state(server)
    sdk = FakeSDK(server)
    sdk.schema = None
    sdk.endpoint += "/"
    other = ResourceState(SimpleNamespace(odps=sdk, default_hints={}), "resource_control_state")
    assert other.identity()["schema"] is None
    assert other.identity()["endpoint"].endswith("/")
    assert other._digest != first._digest


def test_different_keys_have_four_really_overlapping_puts_without_lease_serialization(state):
    store, server = state
    keys = ["key" + str(i) for i in range(4)]
    with store.lock():
        for key in keys:
            store.write(key, {"a": 1})
        barrier = Barrier(4)
        for key in keys:
            server.hooks[("update", store._head_name(key))] = lambda: barrier.wait(timeout=5)
        with ThreadPoolExecutor(max_workers=4) as pool:
            futures = [pool.submit(store.write, key, {"a": 2}) for key in keys]
            for future in futures:
                future.result(timeout=10)
        assert server.max_updates == 4 and store._active_writes == 0
    assert server.max_reads[store._lock_name] == 1
    assert all(store.read(key) == {"a": 2} for key in keys)


def test_same_key_is_serialized_through_revision_and_sha(state):
    store, server = state
    entered, release, second_started = Event(), Event(), Event()
    with store.lock():
        store.write("key", {"a": 1})
        seen = []

        def first_update():
            seen.append("put")
            if len(seen) == 1:
                entered.set()
                assert release.wait(5)

        server.hooks[("update", store._head_name("key"))] = first_update

        def second_write():
            second_started.set()
            store.write("key", {"a": 3})

        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(store.write, "key", {"a": 2})
            try:
                assert entered.wait(5)
                second = pool.submit(second_write)
                assert second_started.wait(5)
                assert seen == ["put"] and store._active_writes == 1
            finally:
                release.set()
            first.result(timeout=5)
            second.result(timeout=5)
        assert seen == ["put", "put"]
        assert store._observed["key"] == (3, sha256(_json_bytes({"a": 3})).hexdigest())
    assert server.max_updates == 1


def test_root_release_waits_for_active_update_and_refuses_new_pins(state, monkeypatch):
    store, server = state
    with store.lock():
        store.write("key", {"a": 1})
    entered, release, closing = Event(), Event(), Event()

    def update():
        entered.set()
        assert release.wait(5)

    server.hooks[("update", store._head_name("key"))] = update
    original_wait = store._write_condition.wait

    def waiting(timeout=None):
        closing.set()
        return original_wait(timeout)

    monkeypatch.setattr(store._write_condition, "wait", waiting)
    context = store.lock()
    context.__enter__()
    with ThreadPoolExecutor(max_workers=2) as pool:
        writer = pool.submit(store.write, "key", {"a": 2})
        try:
            assert entered.wait(5)
            releaser = pool.submit(context.__exit__, None, None, None)
            assert closing.wait(5)
            assert store._lock_name in server.resources and not releaser.done()
            with pytest.raises(JournalLockError):
                store.write("other", {})
        finally:
            release.set()
        writer.result(timeout=5)
        releaser.result(timeout=5)
    assert store._active_writes == 0 and store._lock_name not in server.resources
    assert store.read("key") == {"a": 2}


def test_remote_jobs_durable_boundaries_and_done_reopen_zero_control_sql(state):
    store, server = state
    with store.lock():
        jobs = store.jobs("baseline")
        assert isinstance(jobs, RemoteJobs) and isinstance(jobs, PersistentJobs)
        assert not hasattr(jobs, "directory") and not hasattr(jobs, "path")

        def submit(request):
            attempt = jobs.records["job"]["attempts"][0]
            assert attempt["request_id"] == request and attempt["status"] == "SUBMITTING"
            return Instance()

        def wait(instance):
            assert jobs.records["job"]["attempts"][0]["status"] == "WAITING"

        assert run(jobs, submit=submit, wait=wait) == "business-1"
        assert jobs.attempts == 1
    name = store._head_name("jobs/baseline")
    assert raw(server, name)["revision"] == 3
    assert counts(server, "update") == 2
    assert not any(PAYLOAD["private"].encode() in record["data"] for record in server.resources.values())
    reopened = new_state(server)
    reopened.attach()
    reopened.odps.run_sql = forbidden
    with reopened.lock():
        assert run(reopened.jobs("baseline"), submit=forbidden, recover=forbidden, wait=forbidden) == "business-1"
    assert len(server.sql) == 1, "zero control SQL after namespace initialization"


def test_known_instance_recovery_after_explicit_operator_root_reconciliation_no_submit(state):
    store, server = state
    with pytest.raises(JournalLockError, match="unresolved"), store.lock():
        jobs = store.jobs("baseline")
        with pytest.raises(JournalError):
            run(jobs, wait=lost)
        original = jobs.records["job"]["attempts"][0]
    with pytest.raises(JournalLockError), new_state(server).lock():
        forbidden()
    # Fake operator action after proving original execution safe; never automatic.
    server.resources.pop(store._lock_name)
    reopened = new_state(server)
    reopened.attach()
    recovered = []
    with reopened.lock():
        jobs = reopened.jobs("baseline")
        assert run(jobs, submit=forbidden, reconcile=forbidden,
                   recover=lambda iid: (recovered.append(iid) or Instance(iid))) == original["instance_id"]
        assert recovered == [original["instance_id"]]
        assert jobs.records["job"]["attempts"][0]["request_id"] == original["request_id"]
        assert jobs.attempts == 1
    assert len(server.sql) == 1


def test_unknown_submitting_keeps_root_and_request_without_resubmit(state):
    store, server = state
    with pytest.raises(JournalLockError, match="unresolved"), store.lock():
        jobs = store.jobs("baseline")
        with pytest.raises(JournalError):
            run(jobs, submit=lost)
        original = deepcopy(jobs.records)
        with pytest.raises(JournalError):
            run(store.jobs("baseline"), submit=forbidden, recover=forbidden, wait=forbidden, reconcile=lambda request: None)
        assert jobs.records == original
    assert store.uncertain and store._lock_name in server.resources
    reopened = new_state(server)
    reopened.attach()
    with pytest.raises(JournalLockError), reopened.lock():
        forbidden()
    assert len(server.sql) == 1


@pytest.mark.parametrize("boundary", ["SUBMITTING", "WAITING", "DONE", "FAILED"])
def test_unconfirmed_journal_publication_blocks_next_business_effect(state, boundary, monkeypatch):
    store, server = state
    original = store._publish
    submitted, waited = [], []

    def publish(key, before, value, data):
        document = store._version(key, value["revision"])[2]
        if document["jobs"]["job"]["attempts"][-1]["status"] == boundary:
            op = "create" if before is None else "update"
            server.modes[(op, store._head_name(key))] = "unknown"
        return original(key, before, value, data)

    monkeypatch.setattr(store, "_publish", publish)
    with retained(store, server):
        jobs = store.jobs("baseline")

        def submit(request):
            submitted.append(request)
            return Instance(failed=boundary == "FAILED")

        def wait(instance):
            waited.append(instance.id)
            if boundary == "FAILED":
                lost()

        run(jobs, submit=submit, wait=wait)
    assert len(submitted) == (boundary != "SUBMITTING")
    assert len(waited) == (boundary in ("DONE", "FAILED"))
    with pytest.raises(JournalError):
        run(jobs, submit=forbidden, recover=forbidden, wait=forbidden)


def test_async_receipt_callback_and_independent_job_scopes(state):
    store, _ = state
    with store.lock():
        jobs = store.jobs("baseline")
        alias = store.jobs("baseline")
        child = jobs.child("table_a")
        other = jobs.child("table_b")
        assert jobs._mutex is alias._mutex and jobs._running is alias._running
        assert child._mutex is not other._mutex

        def submit(request):
            with ThreadPoolExecutor(max_workers=1) as pool:
                pool.submit(jobs.record_instance, request, "callback-id").result(timeout=5)
            assert jobs.records["job"]["attempts"][0]["status"] == "WAITING"
            return Instance("callback-id")

        assert run(jobs, submit=submit) == "callback-id"
        assert run(child) == "business-1"
        assert jobs.attempts == child.attempts == 1 and other.attempts == 0


def test_no_filesystem_full_lifecycle_and_no_local_journal_constructor(monkeypatch):
    server = Server()
    with monkeypatch.context() as patch:
        for name in ("open", "mkdir", "makedirs", "write", "replace", "rename", "unlink", "fsync", "stat", "lstat"):
            patch.setattr(os, name, forbidden)
        for name in ("open", "mkdir", "read_bytes", "read_text", "write_bytes", "write_text", "exists"):
            patch.setattr(Path, name, forbidden)
        patch.setattr("builtins.open", forbidden)
        for name in ("atomic_write", "read_json", "_directory_fd"):
            patch.setattr(journal, name, forbidden)
        patch.setattr(PersistentJobs, "__init__", forbidden)
        store = new_state(server)
        store.initialize()
        store.odps.run_sql = forbidden
        with store.lock():
            store.write("config", {"seed": 43})
            assert run(store.jobs("baseline").child("shard1")) == "business-1"
        reopened = new_state(server)
        reopened.attach()
        reopened.odps.run_sql = forbidden
        with reopened.lock():
            assert reopened.read("config") == {"seed": 43}
            assert reopened.exists("jobs/baseline/shard1")
            assert reopened.list_keys("jobs/") == ["jobs/baseline/shard1"]
            assert run(reopened.jobs("baseline").child("shard1"), submit=forbidden, recover=forbidden, wait=forbidden) == "business-1"
    assert len(server.sql) == 1 and store._lock_name not in server.resources


@pytest.mark.parametrize("damage", ["document_sha", "identity", "key", "revision", "owner", "extra"])
def test_immutable_envelope_is_verified_not_only_head(state, damage):
    store, server = state
    with store.lock():
        store.write("key", {"a": 1})
    name = store._version_name("key", 1)
    value = raw(server, name)
    if damage == "owner":
        server.resources[name]["comment"] = "unknown-owner"
    else:
        field, replacement = {
            "document_sha": ("document", {"a": 2}), "identity": ("identitySha", "0" * 64),
            "key": ("key", "hash-collision"), "revision": ("revision", 2), "extra": ("extra", True),
        }[damage]
        value[field] = replacement
        install(server, name, value, store._marker)
    with pytest.raises(JournalError):
        store.read("key", {})
    assert store.uncertain


@pytest.mark.parametrize("change", ["regressed", "unversioned_sha"])
def test_read_checks_previous_revision_and_sha(state, change):
    store, server = state
    with store.lock():
        store.write("key", {"a": 1})
        store.write("key", {"a": 2})
    if change == "regressed":
        install(server, store._head_name("key"), head(store, "key", 1, {"a": 1}), store._marker)
    else:
        install_version(store, server, "key", 2, {"external": True})
        install(server, store._head_name("key"), head(store, "key", 2, {"external": True}), store._marker)
    with pytest.raises(JournalError, match="regressed|without revision"):
        store.read("key")
    assert store.uncertain


def test_identical_noop_does_not_hide_unpublished_next_version(state):
    store, server = state
    with store.lock():
        store.write("key", {"published": 1})
    install_version(store, server, "key", 2, {"orphan": 2})
    with retained(store, server, "unpublished immutable version"):
        store.write("key", {"published": 1})
    assert raw(server, store._head_name("key"))["revision"] == 1


def test_changed_head_between_version_creation_and_put_is_not_overwritten(state):
    store, server = state
    with store.lock():
        store.write("key", {"a": 1})

    def change_head():
        install_version(store, server, "key", 3, {"external": True})
        install(server, store._head_name("key"), head(store, "key", 3, {"external": True}), store._marker)

    server.hooks[("create", store._version_name("key", 2))] = change_head
    with retained(store, server, "head changed before publication"):
        store.write("key", {"a": 2})
    assert counts(server, "update") == 0
    assert raw(server, store._head_name("key"))["revision"] == 3


@pytest.mark.parametrize("damage", ["duplicate", "disappeared", "collision", "unknown_owner"])
def test_invalid_head_listing_fails_closed(state, damage, monkeypatch):
    store, server = state
    with store.lock():
        store.write("key", {})
    name = store._head_name("key")
    resource = store.odps.get_resource(name, **store._address())
    if damage == "duplicate":
        monkeypatch.setattr(store.odps, "list_resources", lambda **kwargs: iter([resource, resource]))
    elif damage == "disappeared":
        server.resources.pop(name)
        monkeypatch.setattr(store.odps, "list_resources", lambda **kwargs: iter([resource]))
    elif damage == "collision":
        value = raw(server, name)
        value["key"] = "another-full-key"
        install(server, name, value, store._marker)
    else:
        server.resources[name]["comment"] = "unknown-owner"
    with pytest.raises(JournalError):
        store.list_keys("")
    assert store.uncertain


def test_pending_job_is_registered_before_write_pin_drops(state, monkeypatch):
    store, server = state
    observed = Event()
    original = store._observe_jobs

    def observe(key, document):
        assert store._active_writes == 1, "pending receipt must precede the pin-release boundary"
        original(key, document)
        observed.set()

    # Exercise the storage boundary directly, before RemoteJobs._save's own
    # observation, to prove a concurrent root exit cannot miss the pending job.
    monkeypatch.setattr(store, "_observe_jobs", observe)
    document = {"version": 1, "jobs": {"job": {"payload_hash": "0" * 64, "attempts": [
        {"attempt": 1, "request_id": "request-1", "instance_id": None, "status": "SUBMITTING"}
    ]}}}
    with pytest.raises(JournalLockError, match="unresolved"), store.lock():
        store.write("jobs/baseline", document)
        assert observed.is_set() and "jobs/baseline" in store._pending_journals
    assert store.uncertain and store._lock_name in server.resources


def test_confirmed_failed_retry_preserves_original_history_and_late_callback(state):
    store, _ = state
    with store.lock():
        jobs = store.jobs("baseline")
        with pytest.raises(JournalError):
            run(jobs, submit=lambda request: Instance("failed-1", failed=True), wait=lost)
        original = deepcopy(jobs.records["job"]["attempts"][0])
        assert original["status"] == "FAILED"
        assert run(jobs, submit=lambda request: Instance("done-2")) == "done-2"
        jobs.record_instance(original["request_id"], original["instance_id"])
        assert jobs.records["job"]["attempts"][0] == original and jobs.attempts == 2


def test_control_reads_use_bounded_content_api_without_sdk_open(state, monkeypatch):
    store, server = state
    monkeypatch.setattr(Resource, "open", forbidden)
    with store.lock():
        store.write("key", {"a": 1})
        start = len(server.events)
        store.write("key", {"a": 2})
        events = server.events[start:]
        assert events.count(("open", store._lock_name)) == 4
        assert events.count(("reload", store._lock_name)) == 4
        assert events.count(("create", store._version_name("key", 2))) == 1
        assert events.count(("update", store._head_name("key"))) == 1
    assert store.read("key") == {"a": 2}
    assert server.max_reads[store._lock_name] == 1


@pytest.mark.parametrize("boundary", ["before_version", "before_head", "after_head", "noop"])
def test_token_loss_at_each_publication_boundary_blocks_success(state, boundary):
    store, server = state
    with store.lock():
        store.write("key", {"a": 1})
    with pytest.raises(JournalLockError), store.lock():
        reads = []

        def root_read():
            reads.append(1)
            target = {"before_version": 2, "before_head": 3, "after_head": 4, "noop": 2}[boundary]
            if len(reads) == target:
                server.resources[store._lock_name]["data"] = b"foreign-token"

        server.hooks[("open", store._lock_name)] = root_read
        with pytest.raises(JournalLockError):
            store.write("key", {"a": 1 if boundary == "noop" else 2})
    assert store.uncertain and store._lock_name in server.resources
    assert counts(server, "update") == (boundary == "after_head")
    assert (store._version_name("key", 2) in server.resources) == (boundary in ("before_head", "after_head"))


@pytest.mark.parametrize("damage", ["short", "long", "remaining"])
def test_bounded_content_requires_exact_size_and_eof(state, monkeypatch, damage):
    store, server = state
    with store.lock():
        store.write("key", {})
    original = store.odps.read_resource

    def read(resource, **kwargs):
        stream = original(resource, **kwargs)
        if resource.name == store._head_name("key"):
            data = stream.getvalue()
            changed = Stream(server, resource.name, data[:-1] if damage == "short" else data + b"x" if damage == "long" else data)
            changed.is_eof = damage != "remaining"
            return changed
        return stream

    monkeypatch.setattr(store.odps, "read_resource", read)
    with pytest.raises(JournalError, match="incomplete resource snapshot"):
        store.read("key")
    assert store.uncertain


def test_installed_sdk_bounded_content_get_skips_stream_size_reload(state, monkeypatch):
    from odps.models import FileResource, Resources
    from odps.models.resourcefile import LocalResourceFile, StreamResourceFile

    store, server = state
    with store.lock():
        store.write("key", {})
    name = store._head_name("key")
    data = server.resources[name]["data"]
    transport, project = Mock(), Mock()
    project.name, project.parent, project._parent = "project", None, None
    resources = Resources(parent=project, client=transport)
    model = FileResource(name=name, parent=resources, client=transport)
    metadata = SimpleNamespace(headers={"x-odps-resource-type": "file", "x-odps-comment": store._marker,
                                       "x-odps-resource-size": str(len(data))})
    content = SimpleNamespace(content=data, headers={"x-odps-resource-has-remaining": "false"})
    transport.get.side_effect = [metadata, content]
    monkeypatch.setattr(Resources, "resource", lambda self, **kwargs: "https://unused.example/resources")
    monkeypatch.setattr(FileResource, "_reload_size", forbidden)
    monkeypatch.setattr(LocalResourceFile, "__init__", forbidden)
    monkeypatch.setattr(StreamResourceFile, "__init__", forbidden)
    monkeypatch.setattr(store.odps, "get_resource", lambda actual, **kwargs: model if actual == name else forbidden())
    found = store._resource(name, resource_state.MAX_HEAD_BYTES)
    assert found[0] == data and transport.get.call_count == 2
    assert transport.get.call_args_list[0].kwargs["action"] == "meta"
    assert transport.get.call_args_list[1].kwargs["params"] == {"rOffset": "0", "rSize": str(resource_state.MAX_HEAD_BYTES + 1)}
    assert transport.get.call_args_list[1].kwargs["stream"] is False


def test_root_delete_unknown_keeps_documents_and_blocks_reacquisition(state):
    store, server = state
    with pytest.raises(JournalLockError), store.lock():
        store.write("key", {"a": 1})
        server.modes[("delete", store._lock_name)] = "unknown"
    assert store.uncertain and store._lock_name in server.resources
    assert store._version_name("key", 1) in server.resources
    assert store._head_name("key") in server.resources
    with pytest.raises(JournalLockError), new_state(server).lock():
        forbidden()
