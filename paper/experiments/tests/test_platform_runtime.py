# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Concrete transport tests: real journals and in-memory SDK/RPC clients only."""
from copy import deepcopy
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
import json

import duckdb
import pytest

from paper.experiments import systemy as dbx, odps
from paper.experiments.journal import JournalError, JournalLockError, read_json
from paper.experiments.tests.test_experiment_flow import config
from paper.experiments.tests.test_ods_resource_state import Server, FakeSDK


def payload(iid="real-statement-1", state="SUCCEEDED", rows=None, columns=None):
    rows = [] if rows is None else rows
    return {"statement_id": iid, "status": {"state": state}, "manifest": {"total_row_count": len(rows),
            "schema": {"columns": [{"name": n, "type_text": k} for n, k in (columns or [])]}},
            "result": {"data_array": rows}}


class Response:
    def __init__(self, value):
        self.value = value
    def raise_for_status(self):
        pass
    def json(self):
        return deepcopy(self.value)


class HTTP:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []
    def post(self, url, **kwargs):
        return self.request("post", url, kwargs)
    def get(self, url, **kwargs):
        return self.request("get", url, kwargs)
    def put(self, url, **kwargs):
        return self.request("put", url, kwargs)
    def request(self, method, url, kwargs):
        self.calls.append((method, url, kwargs))
        response = self.responses.pop(0)
        if isinstance(response, BaseException):
            raise response
        return Response(response)


def runtime(tmp_path, responses):
    raw = config("systemy")
    plan = {"config": raw, "plan_sha256": "1" * 64}
    http = HTTP(responses)
    client = dbx.Statements(raw["target"], http)
    return dbx.SystemYExperiment(client, plan, tmp_path, "unused.jar"), http


def test_systemy_polls_original_id_and_records_it_before_result(tmp_path):
    bench, http = runtime(tmp_path, [payload(state="RUNNING"), payload()])
    bench._run("load", "INSERT INTO owned_source VALUES (1)")
    attempts = next(iter(read_json(tmp_path / "jobs.json")["jobs"].values()))["attempts"]
    assert attempts == [{"attempt": 1, "instance_id": "real-statement-1", "request_id": attempts[0]["request_id"], "status": "DONE"}]
    assert [method for method, _, _ in http.calls] == ["post", "get"]
    assert http.calls[-1][1].endswith("/real-statement-1")
    assert "INSERT" not in (tmp_path / "jobs.json").read_text()  # only payload hash
    assert bench.last["cpu_core_minutes"] is None


@pytest.mark.parametrize("boundary", ["before_id", "after_id", "changed_id", "missing_id"])
def test_systemy_unknown_never_submits_next_write_or_fabricates_id(tmp_path, boundary):
    replies = [TimeoutError("credential-bearing-private-error")] if boundary == "before_id" else (
        [payload(state="RUNNING"), TimeoutError("private-token")] if boundary == "after_id" else
        [payload(state="RUNNING"), payload(iid="another-original")] if boundary == "changed_id" else
        [{"status": {"state": "SUCCEEDED"}}])
    bench, http = runtime(tmp_path, replies)
    with pytest.raises(JournalError):
        bench._run("load", "INSERT INTO owned_source VALUES (1)")
    count = len(http.calls)
    with pytest.raises(JournalError):
        bench._run("next_load", "INSERT INTO owned_source VALUES (2)")
    assert len(http.calls) == count
    attempt = next(iter(read_json(tmp_path / "jobs.json")["jobs"].values()))["attempts"][-1]
    assert attempt["status"] in {"SUBMITTING", "WAITING"}
    assert attempt["instance_id"] == ("real-statement-1" if boundary in {"after_id", "changed_id"} else None)
    assert "private" not in (tmp_path / "jobs.json").read_text()


@pytest.mark.parametrize("rows,total,truncated", [([[1]], 2, False), ([[1], [2]], 2, False), ([[1]], 1, True)])
def test_statement_result_requires_bounded_complete_manifest(rows, total, truncated):
    p = payload(rows=rows, columns=[("value", "BIGINT")]); p["manifest"].update(total_row_count=total, truncated=truncated)
    client = dbx.Statements(config("systemy")["target"], HTTP([]))
    with pytest.raises(ValueError):
        client.result(dbx.Statement(client, p), 1)


@pytest.mark.parametrize("link", ["https://evil.invalid/signed?token=private", "/api/2.0/../evil", "/api/2.0/chunk?token=secret", "/not/api"])
def test_internal_chunk_link_cannot_send_credentials_elsewhere(link):
    p = payload(rows=[], columns=[]); p["result"]["next_chunk_internal_link"] = link
    transport = HTTP([])
    client = dbx.Statements(config("systemy")["target"], transport)
    with pytest.raises(JournalError):
        client.result(dbx.Statement(client, p), 5)
    assert transport.calls == []


def test_upload_overwrite_false_is_not_the_writer_lease(tmp_path):
    http = HTTP([{}])
    client = dbx.Statements(config("systemy")["target"], http)
    path = tmp_path / "fixture.dat"; path.write_bytes(b"R|\n")
    with path.open("rb") as stream:
        client.upload("/Volumes/catalog/schema/staging/fixture.dat", stream)
    assert http.calls[0][0] == "put" and http.calls[0][2]["params"] == {"overwrite": "false"}
    bench, _ = runtime(tmp_path, [])
    with pytest.raises(JournalError):
        bench.check_owner()


@pytest.mark.parametrize("value", [None, True, False, 0.0, -1, "00", "-1", "1e2", float("inf")])
def test_event_counter_unknown_is_not_filled_or_rounded(value):
    assert dbx._int(value) is None


@pytest.mark.parametrize("columns,rows", [([("n", "BIGINT")], [[True]]), ([('n', 'BIGINT')], [['1.1']]),
    ([('n', 'DECIMAL(38,18)')], [['NaN']]), ([('n', 'DOUBLE')], [['Infinity']]),
    ([('a', 'ARRAY<STRING>')], [['[1]']]), ([('a', 'STRING')], [[]]),
    ([('a', 'STRING'), ('A', 'STRING')], [['x', 'y']])])
def test_typed_platform_result_preserves_strict_scalar_failures(columns, rows):
    with pytest.raises(ValueError):
        dbx.typed_result_rows(columns, rows)


def test_typed_platform_decimal_array_null_and_large_int_do_not_round():
    result = dbx.typed_result_rows([('n', 'BIGINT'), ('d', 'DECIMAL(38,18)'), ('a', 'ARRAY<STRING>'), ('s', 'STRING')],
                                 [[str(2**60 + 1), '123456789012345678.123456789012345678', '["x",null,"x"]', None]])[0]
    assert result == {'n': 2**60 + 1, 'd': Decimal('123456789012345678.123456789012345678'), 'a': ['x', None, 'x'], 's': None}


class BusinessInstance:
    def __init__(self, iid, mode):
        self.id, self.mode = iid, mode
        self.start_time = datetime(2026, 1, 1)
        self.end_time = datetime(2026, 1, 1, 0, 0, 1)
    def wait_for_success(self, timeout):
        if self.mode != 'success':
            raise TimeoutError('private-sdk-error')
    def is_terminated(self):
        return self.mode == 'failed'
    def is_successful(self):
        return self.mode == 'success'
    def reload(self):
        pass
    def get_task_detail2(self, task):
        return {'mapReduce': {'summary': 'resource cost: cpu 1.25 Core * Min, memory 2.5 GB * Min'}}


def odps_runtime(tmp_path, mode='success'):
    server = Server()
    sdk = FakeSDK(server)
    instances = {}
    client = SimpleNamespace(odps=sdk, default_hints={}, get_instance=instances.__getitem__)
    raw = config()
    raw['limits']['timeout_seconds'] = 37
    bench = odps.ODPSExperiment(client, {'config': raw, 'plan_sha256': '1' * 64}, tmp_path)
    bench.state.initialize()
    business = []
    def submit(statement, *, on_instance_create, **kwargs):
        business.append(statement)
        iid = 'original-odps-1'
        instances[iid] = BusinessInstance(iid, mode)
        if mode == 'before_id':
            raise TimeoutError('private-before-id')
        on_instance_create(iid)
        if mode == 'after_id':
            raise TimeoutError('private-after-id')
        return instances[iid]
    sdk.run_sql = submit
    return bench, server, business


def test_odps_concrete_submission_uses_real_resource_journal_and_original_iid(tmp_path):
    bench, server, business = odps_runtime(tmp_path)
    with bench.writer():
        bench._run('load', 'INSERT INTO owned_source VALUES (1)')
    assert len(business) == 1 and 'ods-request-sha256' in business[0]
    assert bench.last['instance_id'] == 'original-odps-1'
    assert bench.last['server_lifecycle_seconds'] == 1
    assert bench.last['cpu_core_minutes'] == 1.25
    assert bench.last['memory_gb_minutes'] == 2.5
    assert bench.state._lock_name not in server.resources


@pytest.mark.parametrize('boundary', ['before_id', 'after_id', 'wait'])
def test_odps_unknown_preserves_real_root_and_blocks_next_business_write(tmp_path, boundary):
    bench, server, business = odps_runtime(tmp_path, boundary)
    with pytest.raises(JournalLockError), bench.writer():
        with pytest.raises(JournalError):
            bench._run('load', 'INSERT INTO owned_source VALUES (1)')
    assert len(business) == 1 and bench.state._lock_name in server.resources
    with pytest.raises(JournalError):
        bench._run('next', 'INSERT INTO owned_source VALUES (2)')
    assert len(business) == 1
    docs = [json.loads(r['data']) for n, r in server.resources.items() if '_r' in n and n.startswith('pdoc_')]
    jobs = [d['document']['jobs'] for d in docs if isinstance(d.get('document'), dict) and 'jobs' in d['document']]
    latest = jobs[-1]['1_load']['attempts'][-1]
    assert latest['instance_id'] == (None if boundary == 'before_id' else 'original-odps-1')
    assert 'private-sdk-error' not in json.dumps(docs)


@pytest.mark.parametrize('damage', ['same', 'changed_attribute', 'null_to_value', 'value_to_null'])
def test_full_delete_beforeimage_sql_checks_all_typed_columns(damage):
    # Actual SQL on an independent bounded relation, not a mocked zero gate.
    from paper.experiments.tests.test_direct_transport import fixture_row
    row = fixture_row('D')
    spec = odps.schema.table_specs()['s_warehouse']
    stage = deepcopy(row)
    if damage == 'changed_attribute':
        stage['wrhs_warehouse_desc'] = 'different'
    elif damage == 'null_to_value':
        stage['city'] = None
    elif damage == 'value_to_null':
        stage['wrhs_warehouse_desc'] = None
    columns = ','.join('"' + c['name'] + '" ' + c['type'] for c in spec['columns'])
    with duckdb.connect(config={'enable_external_access': False}) as con:
        con.execute('CREATE TABLE source (' + columns + ')')
        con.execute('CREATE TABLE stage (record_kind STRING,' + columns + ')')
        from paper.experiments.tests.test_direct_transport import insert_rows
        insert_rows(con, 'source', [row]); insert_rows(con, 'stage', [{'record_kind': 'D', **stage}])
        statement = odps.beforeimage_conflicts_sql('source', 'stage', 's_warehouse').replace('`', '"').replace('<=>', 'IS NOT DISTINCT FROM')
        assert con.execute(statement).fetchone() == (0 if damage == 'same' else 1,)


class OfflineReader:
    """SDK boundary only: ODPSExperiment.read still owns iteration and bounds."""
    def __init__(self, rows, count, interrupt_at=None):
        self.rows, self.count, self.interrupt_at = rows, count, interrupt_at
        self.schema = SimpleNamespace(columns=[SimpleNamespace(name='value', type='BIGINT')])
        self.consumed, self.closed, self.exit_type = 0, False, None

    def __enter__(self):
        return self

    def __exit__(self, kind, *_):
        self.closed, self.exit_type = True, kind
        return False

    def __iter__(self):
        for index, row in enumerate(self.rows):
            if index == self.interrupt_at:
                raise KeyboardInterrupt('offline reader interrupted')
            self.consumed += 1
            yield SimpleNamespace(values=row)


def attach_offline_reader(monkeypatch, reader):
    calls = []
    def open_reader(instance, **kwargs):
        calls.append((instance.id, kwargs))
        return reader
    monkeypatch.setattr(BusinessInstance, 'open_reader', open_reader, raising=False)
    return calls


@pytest.mark.parametrize('rows,count,limit', [
    ([[1], [2]], 2, 1), ([[1]], 2, 2), ([[1]], True, 2),
    ([], False, 2), ([[1]], 0, 2), ([[1]], '1', 2),
    ([[1]], None, 2), ([[1]], 1.0, 2),
])
def test_odps_read_rejects_incomplete_or_noninteger_original_reader(tmp_path, monkeypatch, rows, count, limit):
    bench, _, business = odps_runtime(tmp_path)
    reader = OfflineReader(rows, count)
    calls = attach_offline_reader(monkeypatch, reader)
    with bench.writer(), pytest.raises(ValueError, match='Bounded result'):
        bench.read('bounded_metadata', 'SELECT value FROM offline_metadata', limit)
    assert len(business) == 1
    assert calls == [('original-odps-1', {'tunnel': True, 'limit': False})]
    assert reader.closed and reader.consumed <= limit + 1
    assert bench.last['instance_id'] == 'original-odps-1'


@pytest.mark.parametrize('explicit,rows', [(True, []), (True, [[1], [2]]), (False, [[1], [2]])])
def test_odps_read_accepts_exact_count_and_preserves_columns(tmp_path, monkeypatch, explicit, rows):
    bench, _, _ = odps_runtime(tmp_path)
    bench.row_limit = 2
    reader = OfflineReader(rows, len(rows))
    attach_offline_reader(monkeypatch, reader)
    with bench.writer():
        columns, actual = bench.read('bounded_metadata', 'SELECT value FROM offline_metadata', 2 if explicit else None)
    assert columns == [('value', 'BIGINT')] and actual == rows
    assert reader.closed and reader.consumed == len(rows)


def test_odps_read_stops_at_limit_plus_one_without_draining_extra_rows(tmp_path, monkeypatch):
    bench, _, _ = odps_runtime(tmp_path)
    reader = OfflineReader([[n] for n in range(100)], 100)
    attach_offline_reader(monkeypatch, reader)
    with bench.writer(), pytest.raises(ValueError, match='Bounded result'):
        bench.read('bounded_metadata', 'SELECT value FROM offline_metadata', 2)
    assert reader.consumed == 3 and reader.closed


def test_odps_reader_keyboard_interrupt_propagates_and_closes_reader(tmp_path, monkeypatch):
    bench, _, _ = odps_runtime(tmp_path)
    reader = OfflineReader([[1], [2]], 2, interrupt_at=1)
    attach_offline_reader(monkeypatch, reader)
    with bench.writer(), pytest.raises(KeyboardInterrupt, match='offline reader interrupted'):
        bench.read('bounded_metadata', 'SELECT value FROM offline_metadata', 2)
    assert reader.closed and reader.exit_type is KeyboardInterrupt and reader.consumed == 1


@pytest.mark.parametrize('platform', ['odps', 'systemy'])
def test_stop_after_real_durable_intent_prevents_actual_submit(tmp_path, monkeypatch, platform):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    entered, release = Event(), Event()
    if platform == 'odps':
        bench, server, submitted = odps_runtime(tmp_path)
        original_save = bench.state.write
        def persist(key, document):
            original_save(key, document)
            if isinstance(document, dict) and 'jobs' in document:
                attempt = next(iter(document['jobs'].values()))['attempts'][-1]
                if attempt['status'] == 'SUBMITTING':
                    entered.set()
                    assert release.wait(5), 'intent test did not release worker'
        monkeypatch.setattr(bench.state, 'write', persist)
        lease = bench.writer()
    else:
        from contextlib import nullcontext
        bench, http = runtime(tmp_path, [])
        submitted = http.calls
        original_save = bench.jobs._save
        def persist(document):
            original_save(document)
            attempt = next(iter(document['jobs'].values()))['attempts'][-1]
            if attempt['status'] == 'SUBMITTING':
                assert read_json(tmp_path / 'jobs.json') == document
                entered.set()
                assert release.wait(5), 'intent test did not release worker'
        monkeypatch.setattr(bench.jobs, '_save', persist)
        lease = nullcontext()
    from contextlib import nullcontext
    exit_guard = pytest.raises(JournalLockError) if platform == 'odps' else nullcontext()
    with exit_guard, lease, ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(bench._run, 'stopped_load', 'INSERT INTO offline_owned VALUES (1)')
        try:
            assert entered.wait(5), 'real journal did not persist intent'
            bench.stop.stop()
            bench.stop.stop()
        finally:
            release.set()
        with pytest.raises(JournalError):
            future.result(timeout=5)
    assert submitted == [] and bench.events == [] and not bench.active
    with pytest.raises(JournalError):
        bench._run('must_not_follow', 'INSERT INTO offline_owned VALUES (2)')
    assert submitted == []
    if platform == 'odps':
        assert bench.state._lock_name in server.resources  # UNKNOWN retains original root.
        docs = [json.loads(r['data']) for n, r in server.resources.items() if n.startswith('pdoc_') and '_r' in n]
        jobs = [d['document']['jobs'] for d in docs if isinstance(d.get('document'), dict) and 'jobs' in d['document']]
        attempts = next(iter(jobs[-1].values()))['attempts']
    else:
        attempts = next(iter(read_json(tmp_path / 'jobs.json')['jobs'].values()))['attempts']
    assert len(attempts) == 1 and attempts[0]['status'] == 'SUBMITTING' and attempts[0]['instance_id'] is None
    assert attempts[0]['request_id']  # Journal-generated request, never a invented publication ID.


def test_stop_keeps_serialized_reentrant_admission_without_restoring_retired_pool():
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from paper.experiments.common import Stop
    stop = Stop(config()['limits'])
    entered, release = Event(), Event()
    order = []
    def first():
        entered.set()
        assert release.wait(5)
        return stop.admit(lambda: order.append('nested') or 'first')
    with ThreadPoolExecutor(max_workers=4) as executor:
        future = executor.submit(stop.admit, first)
        try:
            assert entered.wait(5)
            acquired = stop.lock.acquire(blocking=False)
            if acquired:
                stop.lock.release()
            assert not acquired, 'operation must retain the admission RLock'
            queued = [executor.submit(stop.admit, lambda: order.append('queued') or 'queued') for _ in range(3)]
        finally:
            release.set()
        assert future.result(timeout=5) == 'first'
        assert [f.result(timeout=5) for f in queued] == ['queued'] * 3
    assert order == ['nested', 'queued', 'queued', 'queued']
    stop.stop(); stop.stop()
    with pytest.raises(JournalError, match='STOPPED'):
        stop.admit(lambda: pytest.fail('post-stop operation ran'))


@pytest.mark.parametrize('platform', ['odps', 'systemy'])
@pytest.mark.parametrize('endpoint', [
    'https://user:offline_secret@host.invalid/api', 'https://user@host.invalid/api',
    'https://:offline_secret@host.invalid/api', 'https://@host.invalid/api',
    'https://host.invalid/api?token=offline_secret', 'https://host.invalid/api#offline_secret',
    'http://host.invalid/api', 'https://host.invalid/white space',
])
def test_checked_endpoint_rejects_userinfo_and_tokens_before_client(tmp_path, monkeypatch, platform, endpoint):
    from paper.experiments import common, run
    raw = config(platform)
    raw['target']['endpoint' if platform == 'odps' else 'host'] = endpoint
    path = tmp_path / 'offline-invalid-config.json'
    path.write_text(json.dumps(raw))
    touched = []
    def forbidden(*args, **kwargs):
        touched.append(True)
        pytest.fail('invalid public config reached client or artifact preparation')
    monkeypatch.setattr(odps, 'connect', forbidden)
    monkeypatch.setattr(dbx, 'connect', forbidden)
    monkeypatch.setattr(common.java, 'artifact_fingerprint', forbidden)
    with pytest.raises(ValueError):
        common.checked_config(raw)
    with pytest.raises(ValueError):
        run.main(['--config', str(path), '--jar', str(tmp_path / 'not-read.jar'), '--execute',
                  '--connection', str(tmp_path / 'not-read-connection.json'),
                  '--output', str(tmp_path / 'not-created')])
    assert touched == [] and not (tmp_path / 'not-created').exists()


@pytest.mark.parametrize('platform,field', [
    ('odps', 'project'), ('odps', 'schema'), ('odps', 'namespace'),
    ('systemy', 'catalog'), ('systemy', 'schema'), ('systemy', 'namespace'),
])
@pytest.mark.parametrize('value', ['other.namespace', '../foreign', "x'; DROP TABLE y;--", 'x\n', '', None, 'x' * 81])
def test_checked_target_and_namespace_reject_unsafe_coordinates_before_client(tmp_path, monkeypatch, platform, field, value):
    from paper.experiments import common, run
    raw = config(platform)
    (raw if field == 'namespace' else raw['target'])[field] = value
    path = tmp_path / 'offline-invalid-config.json'
    path.write_text(json.dumps(raw))
    calls = []
    def forbidden(*args, **kwargs):
        calls.append(True)
        pytest.fail('invalid identifier reached client')
    monkeypatch.setattr(odps, 'connect', forbidden)
    monkeypatch.setattr(dbx, 'connect', forbidden)
    with pytest.raises(ValueError):
        common.checked_config(raw)
    with pytest.raises(ValueError):
        run.main(['--config', str(path), '--jar', str(tmp_path / 'not-read.jar'), '--execute'])
    assert calls == []


SELECTION_CASES = [
    ("ads_order_item_collections", "arbitrary-member", "dws_sales_lines"),
    ("ads_channel_month", "tie-permitted-argmax", "dws_channel_day"),
]


@pytest.mark.parametrize("case", SELECTION_CASES)
@pytest.mark.parametrize("candidates", [None, {}, {"left": []}, {"right": []}])
def test_missing_selection_candidates_are_not_certified_even_for_empty_outputs(case, candidates):
    from ivmark.workload.validation import validate_node
    result = validate_node({"name": case[0], "result_semantics": case[1]}, [], [], candidates=candidates)
    assert result["comparison_status"] == "NOT_COMPARABLE"
    assert result["reason"] == "MISSING_SELECTION_INPUT"


def selection_comparison(platform, case):
    """Host-side validation only: SystemY judges these semantics inside the warehouse
    (test_systemy_server_compare.py), ODPS still reads the results here."""
    """Typed SDK/RPC read boundary; real _compare/compare and core validator run offline."""
    from datetime import date
    name, semantics, upstream = case
    cls = odps.ODPSExperiment if platform == "odps" else dbx.SystemYExperiment
    bench = cls.__new__(cls)
    node = {"name": name, "result_semantics": semantics}
    bench.maps = {s: {n: "offline_" + n + "_" + s for n in (name, upstream)} for s in ("inc", "full")}
    if semantics == "arbitrary-member":
        input_cols = [("channel", "STRING"), ("order_id", "STRING"), ("item_id", "STRING"),
                      ("line_number", "BIGINT"), ("sold_date", "DATE"), ("gross", "DECIMAL(38,18)")]
        inputs = [["store", "large-order", item, 2**60 + index, date(2026, 1, 1),
                   Decimal("123456789012345678.123456789012345678")]
                  for index, item in enumerate([None, "a", "b", "b"])]
        # Include an actual duplicate bag row, a full-NULL group and the same order in another channel.
        inputs += [deepcopy(inputs[-1]), ["store", "null-order", None, 1, None, None],
                   ["web", "large-order", "web-item", 1, date(2026, 1, 2), Decimal("0")]]
        output_cols = [("channel", "STRING"), ("order_id", "STRING"), ("line_count", "BIGINT"),
                       ("known_item_count", "BIGINT"), ("unknown_item_count", "BIGINT"),
                       ("item_ids", "ARRAY<STRING>"), ("distinct_item_ids", "ARRAY<STRING>"),
                       ("preview_item_id", "STRING")]
        left = [["store", "large-order", 5, 4, 1, ["a", "b", "b", "b"], ["a", "b"], "a"],
                ["store", "null-order", 1, 0, 1, [], [], None],
                ["web", "large-order", 1, 1, 0, ["web-item"], ["web-item"], "web-item"]]
        right = deepcopy(left)
        right[0][-1] = "b"
    elif semantics in {"tie-permitted-top-k", "unordered-array-membership"}:
        input_cols = [("customer_id", "STRING"), ("item_ids", "ARRAY<STRING>"), ("order_count", "BIGINT"),
                      ("line_count", "BIGINT"), ("unknown_item_count", "BIGINT")]
        inputs = [["customer-" + str(index), ["a", "b"], 20 - index if index < 9 else 1,
                   20 - index if index < 9 else 2, 0] for index in range(11)]
        output_cols = input_cols + [("customer_rank", "BIGINT")]
        left = [deepcopy(row) + [index + 1] for index, row in enumerate(inputs[:10])]
        right = deepcopy(left)
        right[-1] = deepcopy(inputs[-1]) + [10]
        if semantics == "unordered-array-membership":
            output_cols = input_cols
            left, right = deepcopy(inputs), deepcopy(list(reversed(inputs)))
        for row in right:
            row[1].reverse()  # Set ordering and cutoff tie choice are independently legal.
    elif semantics == "floating-statistics":
        from paper.experiments.tests.test_pipeline_server_compare import distribution
        row = distribution(month=date(2026, 1, 1))
        output_cols = [(field, "DATE" if field == "month_start" else
                        "STRING" if field in {"channel", "distribution_status"} else
                        "DOUBLE" if field.endswith("_known") else "BIGINT") for field in row]
        input_cols, inputs = [("order_id", "STRING")], []
        left = [list(row.values())]
        right = deepcopy(left)
        for index, (field, kind) in enumerate(output_cols):
            if kind == "DOUBLE":
                right[0][index] += 5e-10
    elif semantics == "approximate":
        input_cols = [("channel", "STRING"), ("sold_date", "DATE"), ("buyer_sk", "BIGINT"),
                      ("order_id", "STRING"), ("line_number", "BIGINT"), ("item_id", "STRING"),
                      ("gross", "DECIMAL(38,18)")]
        inputs = [["store", date(2026, 1, 1), buyer, "order-" + str(index), 2**60 + index, "item",
                   Decimal("123456789012345678.123456789012345678")]
                  for index, buyer in enumerate([1, 1, 2, 2, None])]
        inputs += [["web", date(2026, 2, 1), None, "anonymous-order", 1, None, None]]
        output_cols = [("channel", "STRING"), ("month_start", "DATE"), ("named_line_count", "BIGINT"),
                       ("anonymous_line_count", "BIGINT"), ("approximate_buyers", "BIGINT")]
        left = [["store", date(2026, 1, 1), 4, 1, 1], ["web", date(2026, 2, 1), 0, 1, 0]]
        right = deepcopy(left)
        right[0][-1] = 3
    else:
        input_cols = [("channel", "STRING"), ("sold_date", "DATE"), ("order_count", "BIGINT"),
                      ("gross_known", "DECIMAL(38,18)"), ("gross_unknown", "BIGINT"),
                      ("refund_known", "DECIMAL(38,18)"), ("refund_unknown", "BIGINT"),
                      ("net_known", "DECIMAL(38,18)")]
        inputs = [["store", date(2026, 1, day), count, Decimal("12.123456789012345678"), 0,
                   Decimal("2.000000000000000001"), 0, Decimal("10.123456789012345677")]
                  for day, count in [(1, 7), (2, 7), (3, 2)]]
        inputs += [["web", date(2026, 2, 1), 1, Decimal("1"), 0, Decimal("0"), 0, Decimal("1")]]
        output_cols = [("channel", "STRING"), ("month_start", "DATE"), ("order_count", "BIGINT"),
                       ("gross_known", "DECIMAL(38,18)"), ("gross_unknown", "BIGINT"),
                       ("gross_total", "DECIMAL(38,18)"), ("refund_known", "DECIMAL(38,18)"),
                       ("refund_unknown", "BIGINT"), ("refund_total", "DECIMAL(38,18)"),
                       ("net_known", "DECIMAL(38,18)"), ("net_total", "DECIMAL(38,18)"),
                       ("peak_day_order_count", "BIGINT"), ("peak_order_date", "DATE")]
        left = [["store", date(2026, 1, 1), 16, Decimal("36.370370367037037034"), 0,
                 Decimal("36.370370367037037034"), Decimal("6.000000000000000003"), 0,
                 Decimal("6.000000000000000003"), Decimal("30.370370367037037031"),
                 Decimal("30.370370367037037031"), 7, date(2026, 1, 1)],
                ["web", date(2026, 2, 1), 1, Decimal("1"), 0, Decimal("1"), Decimal("0"),
                 0, Decimal("0"), Decimal("1"), Decimal("1"), 1, date(2026, 2, 1)]]
        right = deepcopy(left)
        right[0][-1] = date(2026, 1, 2)
    relations = {}
    for side, outputs in (("inc", left), ("full", right)):
        relations[bench.maps[side][name]] = [deepcopy(output_cols), deepcopy(outputs)]
        relations[bench.maps[side][upstream]] = [deepcopy(input_cols), deepcopy(inputs)]
    current = {table: ("original-identity-" + table, 3) for table in relations}
    bench.output_versions = {n: {bench.maps[s][n]: current[bench.maps[s][n]] for s in ("inc", "full")}
                             for n in (name, upstream)}
    if semantics == "approximate":
        relations["offline_exact_oracle"] = [output_cols[:-1] + [("exact_buyers", "BIGINT")],
                                             [["store", date(2026, 1, 1), 4, 1, 2],
                                              ["web", date(2026, 2, 1), 0, 1, 0]]]
        if platform == "odps":
            def get_table(table, **kwargs):
                return SimpleNamespace(reload=lambda: None, table_schema=SimpleNamespace(columns=[
                    SimpleNamespace(name=n, type=k) for n, k in relations[table][0]]))
            bench.client = SimpleNamespace(odps=SimpleNamespace(get_table=get_table))
            bench.state = SimpleNamespace(_address=lambda: {})
    calls = []
    def read(key, statement, limit=None):
        import re
        from collections import Counter
        calls.append((key, statement))
        if key == "oracle_input_compare":
            # Real structural multiplicity check on complete toy inputs at the fake read boundary.
            def freeze(value):
                return tuple(freeze(v) for v in value) if isinstance(value, list) else value
            a = Counter(freeze(row) for row in relations[bench.maps["inc"][upstream]][1])
            b = Counter(freeze(row) for row in relations[bench.maps["full"][upstream]][1])
            left_only, right_only = sum((a - b).values()), sum((b - a).values())
            if platform == "odps":
                return [("difference_groups", "BIGINT"), ("left_only", "BIGINT"), ("right_only", "BIGINT")], [
                    [len(a - b) + len(b - a), left_only, right_only]]
            return [("difference_groups", "BIGINT")], [[left_only + right_only]]
        table = "offline_exact_oracle" if key == "exact_oracle" else re.search(r"FROM `?([A-Za-z0-9_]+)`?", statement)[1]
        columns, rows = deepcopy(relations[table])
        if "LIMIT 0" in statement:
            rows = []
        if platform == "systemy":
            def wire(value):
                if value is None or type(value) is str:
                    return value
                if isinstance(value, list):
                    return json.dumps(value)
                if isinstance(value, date):
                    return value.isoformat()
                return str(value)
            rows = [[wire(value) for value in row] for row in rows]
        return columns, rows
    bench.read = read
    bench.version = current.__getitem__
    return bench, node, upstream, relations, current, calls


@pytest.mark.parametrize("platform", ["odps"])
@pytest.mark.parametrize("case", SELECTION_CASES)
def test_selection_compare_binds_complete_typed_inc_and_full_inputs(monkeypatch, platform, case):
    from ivmark.workload import validation
    bench, node, upstream, relations, _, calls = selection_comparison(platform, case)
    original = validation.validate_node
    observed = []
    def validate(node, left, right, **kwargs):
        observed.append((left, right, kwargs))
        return original(node, left, right, **kwargs)
    monkeypatch.setattr(validation, "validate_node", validate)
    result = bench.compare(node)
    assert result["comparison_status"] == "SEMANTICALLY_VALID"
    left, right, kwargs = observed[0]
    assert left != right  # Legal, genuinely different arbitrary/tied choices.
    expected = {}
    for side, label in (("inc", "left"), ("full", "right")):
        cols, rows = relations[bench.maps[side][upstream]]
        expected[label] = [dict(zip([c[0] for c in cols], row)) for row in rows]
    assert kwargs["candidates"] == expected and kwargs["oracle"] is None
    assert [k for k, _ in calls if k.startswith("selection_")] == ["selection_left", "selection_right"]
    assert validation.SELECTION_INPUTS[node["result_semantics"]] == upstream


@pytest.mark.parametrize("platform", ["odps"])
@pytest.mark.parametrize("case", SELECTION_CASES)
@pytest.mark.parametrize("damage", ["removed_row", "extra_duplicate", "changed_payload"])
def test_unaligned_selection_input_bags_never_pass(platform, case, damage):
    bench, node, upstream, relations, _, _ = selection_comparison(platform, case)
    rows = relations[bench.maps["full"][upstream]][1]
    if damage == "removed_row":
        rows.pop(0)
    elif damage == "extra_duplicate":
        rows.append(deepcopy(rows[0]))
    else:
        rows[0][-1] = Decimal("99")  # Even a non-selection upstream field belongs to the input bag.
    result = bench.compare(node)
    assert result["comparison_status"] == "NOT_COMPARABLE"
    assert result["reason"] == "UNALIGNED_SELECTION_INPUT"


@pytest.mark.parametrize("platform", ["odps"])
@pytest.mark.parametrize("case", SELECTION_CASES)
@pytest.mark.parametrize("side", ["inc", "full"])
@pytest.mark.parametrize("damage", ["illegal_choice", "omitted_group", "projection"])
def test_selection_compare_independently_rejects_bad_outputs(platform, case, side, damage):
    from datetime import date
    bench, node, _, relations, _, _ = selection_comparison(platform, case)
    rows = relations[bench.maps[side][node["name"]]][1]
    if damage == "illegal_choice":
        rows[0][-1] = "foreign" if case[1] == "arbitrary-member" else date(2026, 1, 3)
    elif damage == "omitted_group":
        rows.pop()
    else:
        rows[0][2] += 1
    assert bench.compare(node)["comparison_status"] in {"COMPARE_FAILED", "BAG_DIFFERENT"}


@pytest.mark.parametrize("platform", ["odps"])
@pytest.mark.parametrize("side", ["inc", "full"])
@pytest.mark.parametrize("damage", ["mixed_null", "all_null_nonnull", "wrong_peak"])
def test_selection_null_and_peak_contracts_are_independently_enforced(platform, side, damage):
    case = SELECTION_CASES[1] if damage == "wrong_peak" else SELECTION_CASES[0]
    bench, node, _, relations, _, _ = selection_comparison(platform, case)
    rows = relations[bench.maps[side][node["name"]]][1]
    if damage == "mixed_null":
        rows[0][-1] = None
    elif damage == "all_null_nonnull":
        rows[1][-1] = "not-in-all-null-group"
    else:
        rows[0][-2] += 1
    assert bench.compare(node)["comparison_status"] == "COMPARE_FAILED"


@pytest.mark.parametrize("platform", ["odps"])
@pytest.mark.parametrize("case", SELECTION_CASES)
@pytest.mark.parametrize("damage", ["name", "type", "order", "width", "short_row", "long_row"])
def test_selection_candidate_schema_and_width_must_be_complete(platform, case, damage):
    bench, node, upstream, relations, _, _ = selection_comparison(platform, case)
    cols, rows = relations[bench.maps["full"][upstream]]
    if damage == "name":
        cols[0] = ("wrong_name", cols[0][1])
    elif damage == "type":
        cols[-1] = (cols[-1][0], "DOUBLE")
    elif damage == "order":
        cols.reverse()
    elif damage == "width":
        cols.pop()
    elif damage == "short_row":
        rows[0].pop()
    else:
        rows[0].append("unreported-cell")
    if damage.endswith("row"):
        with pytest.raises(ValueError, match="Incomplete"):
            bench.compare(node)
    else:
        assert bench.compare(node)["comparison_status"] == "SCHEMA_MISMATCH"


@pytest.mark.parametrize("platform", ["odps"])
@pytest.mark.parametrize("case", SELECTION_CASES)
@pytest.mark.parametrize("damage", ["missing_schema", "missing_group", "empty_domain"])
def test_equal_empty_outputs_cannot_hide_missing_selection_domain(platform, case, damage):
    bench, node, upstream, relations, _, _ = selection_comparison(platform, case)
    for side in ("inc", "full"):
        relations[bench.maps[side][node["name"]]][1] = []
        if damage == "missing_schema":
            relations[bench.maps[side][upstream]] = [[], []]
        elif damage == "empty_domain":
            relations[bench.maps[side][upstream]][1] = []
    if damage == "missing_schema":
        with pytest.raises(ValueError):
            bench.compare(node)
    else:
        result = bench.compare(node)
        assert result["comparison_status"] == ("SEMANTICALLY_VALID" if damage == "empty_domain" else "COMPARE_FAILED")


@pytest.mark.parametrize("platform", ["odps"])
@pytest.mark.parametrize("case", SELECTION_CASES)
@pytest.mark.parametrize("side", ["inc", "full"])
def test_missing_selection_read_or_receipt_cannot_claim_success(platform, case, side):
    from paper.experiments.common import PublicationUnverified
    bench, node, upstream, relations, _, calls = selection_comparison(platform, case)
    target = bench.maps[side][upstream]
    recorded = bench.output_versions[upstream].pop(target)
    with pytest.raises(PublicationUnverified, match="Missing original selection"):
        bench.compare(node)
    assert calls == []
    bench.output_versions[upstream][target] = recorded
    relations.pop(target)
    with pytest.raises(KeyError):
        bench.compare(node)


@pytest.mark.parametrize("platform", ["odps"])
@pytest.mark.parametrize("case", SELECTION_CASES)
@pytest.mark.parametrize("side", ["inc", "full"])
@pytest.mark.parametrize("relation", ["upstream", "output"])
@pytest.mark.parametrize("when", ["before", "output_read", "candidate_read"])
def test_selection_upstream_and_output_version_drift_rejects_equal_results(platform, case, side, relation, when):
    from paper.experiments.common import PublicationUnverified
    bench, node, upstream, _, current, calls = selection_comparison(platform, case)
    target = bench.maps[side][upstream if relation == "upstream" else node["name"]]
    original = bench.read
    def drift(key, statement, limit=None):
        answer = original(key, statement, limit)
        trigger = "selection_right" if when == "candidate_read" else (
            "compare_right" if platform == "odps" else "right")
        if key == trigger:
            current[target] = ("replaced-identity", 3)  # Same numeric version, new table identity.
        return answer
    bench.read = drift
    if when == "before":
        current[target] = (current[target][0], 4)
    with pytest.raises(PublicationUnverified):
        bench.compare(node)
    if when == "before":
        assert calls == []


@pytest.mark.parametrize("platform", ["odps"])
@pytest.mark.parametrize("case", SELECTION_CASES)
def test_selection_version_guard_keeps_original_receipt_copy_during_read(platform, case):
    from paper.experiments.common import PublicationUnverified
    bench, node, upstream, _, current, _ = selection_comparison(platform, case)
    target = bench.maps["full"][upstream]
    original = bench.read
    def replace_receipt(key, statement, limit=None):
        answer = original(key, statement, limit)
        if key == "selection_right":
            current[target] = ("replacement", 4)
            bench.output_versions[upstream][target] = current[target]
        return answer
    bench.read = replace_receipt
    with pytest.raises(PublicationUnverified, match="Selection input changed"):
        bench.compare(node)


TOPK_CASE = ("ads_recent_customer_top10", "tie-permitted-top-k", "dws_recent_customer_items")
APPROXIMATE_CASE = ("ads_monthly_buyer_reach", "approximate", "dws_sales_lines")
FLOAT_CASE = ("ads_order_value_distribution", "floating-statistics", "dws_sales_orders")
COLLECTION_CASE = ("dws_recent_customer_items", "unordered-array-membership", "dwd_recent_store_sales")


@pytest.mark.parametrize("platform", ["odps"])
@pytest.mark.parametrize("case,status", [(TOPK_CASE, "SEMANTICALLY_VALID"),
                                        (APPROXIMATE_CASE, "APPROXIMATE_WITHIN_TOLERANCE"),
                                        (FLOAT_CASE, "NUMERICAL_WITHIN_TOLERANCE"),
                                        (COLLECTION_CASE, "SEMANTICALLY_VALID")])
def test_new_semantic_adapters_bind_typed_payloads_and_use_success_status(monkeypatch, platform, case, status):
    from ivmark.workload import validation
    bench, node, upstream, relations, _, calls = selection_comparison(platform, case)
    original = validation.validate_node
    observed = []
    def validate(node, left, right, **kwargs):
        observed.append((left, right, kwargs))
        return original(node, left, right, **kwargs)
    monkeypatch.setattr(validation, "validate_node", validate)
    result = bench.compare(node)
    assert result["comparison_status"] == status
    left, right, kwargs = observed[0]
    assert left != right
    assert "clocks" not in kwargs  # No fabricated alignment of native wall clocks.
    if case == TOPK_CASE:
        assert kwargs["oracle"] is None
        for side, label in (("inc", "left"), ("full", "right")):
            columns, rows = relations[bench.maps[side][upstream]]
            assert kwargs["candidates"][label] == [dict(zip([c[0] for c in columns], row)) for row in rows]
        assert [k for k, _ in calls if k.startswith("selection_")] == ["selection_left", "selection_right"]
    elif case == APPROXIMATE_CASE:
        assert kwargs["candidates"] is None
        columns, rows = relations["offline_exact_oracle"]
        assert kwargs["oracle"] == [dict(zip([c[0] for c in columns], row)) for row in rows]
        assert all("exact_buyers" in row and "approximate_buyers" not in row for row in kwargs["oracle"])
        assert Decimal(result["errors"][0]["cross_mode_relative_deviation"]) == Decimal("1")
        assert result["comparison_status"] == "APPROXIMATE_WITHIN_TOLERANCE"  # Deviation is diagnostic only.
        sql = next(sql for key, sql in calls if key == "exact_oracle")
        expected = odps.rewrite(validation.EXACT_BUYERS_SQL, bench.maps["full"]) if platform == "odps" else (
            dbx.translate(validation.EXACT_BUYERS_SQL, bench.maps["full"]))
        assert sql == expected
        assert "COUNT(DISTINCT buyer_sk) AS exact_buyers" in sql
        assert bench.maps["full"][upstream] in sql
        assert [k for k, _ in calls if k.startswith("oracle_input")] == (
            ["oracle_input_compare"] if platform == "odps" else
            ["oracle_input_schema", "oracle_input_full_schema", "oracle_input_compare"])
    elif case == COLLECTION_CASE:
        assert kwargs["oracle"] is None and kwargs["candidates"] is None
        assert all(row["item_ids"] == ["a", "b"] for row in left)
        assert all(row["item_ids"] == ["b", "a"] for row in right)
    else:
        assert kwargs["oracle"] is None and kwargs["candidates"] is None
        assert len(left[0]) == 11
        assert all(type(left[0][field]) is float for field in validation.FLOAT_COLUMNS)


@pytest.mark.parametrize("platform", ["odps"])
def test_approximate_reference_sql_is_the_shared_exact_template_not_regex_estimator_replacement(monkeypatch, platform):
    from ivmark.workload import validation
    bench, node, _, _, _, _ = selection_comparison(platform, APPROXIMATE_CASE)
    module, function = (odps, "rewrite") if platform == "odps" else (dbx, "translate")
    original = getattr(module, function)
    templates = []
    def adapt(sql, mapping, *args, **kwargs):
        templates.append(sql)
        return original(sql, mapping, *args, **kwargs)
    monkeypatch.setattr(module, function, adapt)
    assert bench.compare(node)["comparison_status"] == "APPROXIMATE_WITHIN_TOLERANCE"
    assert templates == [validation.EXACT_BUYERS_SQL]


@pytest.mark.parametrize("platform", ["odps"])
@pytest.mark.parametrize("case", [TOPK_CASE, APPROXIMATE_CASE])
@pytest.mark.parametrize("side", ["inc", "full"])
@pytest.mark.parametrize("damage", ["missing_receipt", "null_receipt", "wrong_identity", "wrong_version", "missing_mapping"])
def test_topk_and_oracle_original_input_binding_is_fail_closed(platform, case, side, damage):
    from paper.experiments.common import PublicationUnverified
    bench, node, upstream, _, current, calls = selection_comparison(platform, case)
    target = bench.maps[side][upstream]
    if damage == "missing_receipt":
        bench.output_versions[upstream].pop(target)
    elif damage == "null_receipt":
        bench.output_versions[upstream][target] = None
    elif damage == "wrong_identity":
        current[target] = ("replacement-with-same-version", current[target][1])
    elif damage == "wrong_version":
        current[target] = (current[target][0], current[target][1] + 1)
    else:
        bench.maps[side].pop(upstream)
    with pytest.raises((PublicationUnverified, KeyError)):
        bench.compare(node)
    assert calls == []


@pytest.mark.parametrize("platform", ["odps"])
@pytest.mark.parametrize("case", [TOPK_CASE, APPROXIMATE_CASE])
@pytest.mark.parametrize("damage", ["removed_row", "extra_duplicate", "changed_payload"])
def test_topk_and_oracle_complete_upstream_bags_must_match(platform, case, damage):
    bench, node, upstream, relations, _, calls = selection_comparison(platform, case)
    rows = relations[bench.maps["full"][upstream]][1]
    if damage == "removed_row":
        rows.pop(0)
    elif damage == "extra_duplicate":
        rows.append(deepcopy(rows[0]))
    else:
        rows[0][-1] = 1 if case == TOPK_CASE else Decimal("99")
    result = bench.compare(node)
    if case == TOPK_CASE and damage == "extra_duplicate":
        assert result["comparison_status"] == "COMPARE_FAILED"
        assert "unique" in result["comparison_error"]  # Duplicate customer violates the candidate grain itself.
    else:
        assert result["comparison_status"] == "NOT_COMPARABLE"
        assert result["reason"] == ("UNALIGNED_SELECTION_INPUT" if case == TOPK_CASE else "UNALIGNED_ORACLE_INPUT")
    if case == APPROXIMATE_CASE:
        assert "exact_oracle" not in [key for key, _ in calls]


@pytest.mark.parametrize("platform", ["odps"])
@pytest.mark.parametrize("case", [TOPK_CASE, APPROXIMATE_CASE])
@pytest.mark.parametrize("side", ["inc", "full"])
@pytest.mark.parametrize("relation", ["upstream", "output"])
@pytest.mark.parametrize("stage", ["output", "reference", "receipt_replaced"])
def test_topk_and_oracle_versions_stay_bound_through_reference_reads(platform, case, side, relation, stage):
    from paper.experiments.common import PublicationUnverified
    bench, node, upstream, _, current, _ = selection_comparison(platform, case)
    source = upstream if relation == "upstream" else node["name"]
    target = bench.maps[side][source]
    original = bench.read
    reference_key = "selection_right" if case == TOPK_CASE else "exact_oracle"
    def drift(key, statement, limit=None):
        answer = original(key, statement, limit)
        trigger = ("compare_right" if platform == "odps" else "right") if stage == "output" else reference_key
        if key == trigger:
            current[target] = ("replacement-identity", 4)
            if stage == "receipt_replaced" and relation == "upstream":
                bench.output_versions[source][target] = current[target]
        return answer
    bench.read = drift
    with pytest.raises(PublicationUnverified):
        bench.compare(node)


@pytest.mark.parametrize("platform", ["odps"])
@pytest.mark.parametrize("side", ["inc", "full"])
@pytest.mark.parametrize("damage", ["over_threshold", "zero_truth", "illegal_count", "missing_group"])
def test_approximate_adapter_rejects_each_bad_estimator_even_when_modes_match(platform, side, damage):
    bench, node, _, relations, _, _ = selection_comparison(platform, APPROXIMATE_CASE)
    rows = relations[bench.maps[side][node["name"]]][1]
    if damage == "over_threshold":
        rows[0][-1] = 4
    elif damage == "zero_truth":
        rows[1][-1] = 1
    elif damage == "illegal_count":
        rows[0][-1] = -1
    else:
        rows.pop()
    assert bench.compare(node)["comparison_status"] in {"BAG_DIFFERENT", "COMPARE_FAILED"}


@pytest.mark.parametrize("platform", ["odps"])
@pytest.mark.parametrize("damage", ["legacy_column", "missing_group", "wrong_count", "missing_read"])
def test_approximate_adapter_cannot_certify_missing_or_nonexact_reference(platform, damage):
    bench, node, _, relations, _, _ = selection_comparison(platform, APPROXIMATE_CASE)
    columns, rows = relations["offline_exact_oracle"]
    if damage == "legacy_column":
        columns[-1] = ("approximate_buyers", "BIGINT")
    elif damage == "missing_group":
        rows.pop()
    elif damage == "wrong_count":
        rows[0][2] += 1
    else:
        relations.pop("offline_exact_oracle")
        with pytest.raises(KeyError):
            bench.compare(node)
        return
    assert bench.compare(node)["comparison_status"] == "COMPARE_FAILED"


@pytest.mark.parametrize("platform", ["odps"])
@pytest.mark.parametrize("side", ["inc", "full"])
@pytest.mark.parametrize("damage", ["omitted_higher", "duplicate_rank", "foreign_payload", "too_short", "null_member"])
def test_topk_adapter_retains_negative_selection_and_nonnull_member_rules(platform, side, damage):
    bench, node, _, relations, _, _ = selection_comparison(platform, TOPK_CASE)
    rows = relations[bench.maps[side][node["name"]]][1]
    if damage == "omitted_higher":
        rows[0] = ["customer-10", ["a", "b"], 1, 2, 0, 1]
    elif damage == "duplicate_rank":
        rows[1][-1] = 1
    elif damage == "foreign_payload":
        rows[0][1] = ["foreign"]
    elif damage == "too_short":
        rows.pop()
    else:
        rows[0][1] = ["a", None]
    assert bench.compare(node)["comparison_status"] == "COMPARE_FAILED"


@pytest.mark.parametrize("platform", ["odps"])
@pytest.mark.parametrize("field", ["mean_known", "variance_known", "stddev_known", "median_known", "p90_known"])
def test_floating_semantic_adapters_reject_outside_tolerance_for_each_a26_statistic(platform, field):
    bench, node, _, relations, _, _ = selection_comparison(platform, FLOAT_CASE)
    columns, rows = relations[bench.maps["full"][node["name"]]]
    rows[0][[c[0] for c in columns].index(field)] += 1e-6
    assert bench.compare(node)["comparison_status"] == "BAG_DIFFERENT"


@pytest.mark.parametrize("platform", ["odps"])
@pytest.mark.parametrize("damage", ["name", "type", "order", "width", "empty_schema"])
def test_approximate_original_upstream_schema_cannot_be_hidden_by_matching_outputs(platform, damage):
    bench, node, upstream, relations, _, calls = selection_comparison(platform, APPROXIMATE_CASE)
    columns = relations[bench.maps["full"][upstream]][0]
    if damage == "name":
        columns[0] = ("wrong_channel", "STRING")
    elif damage == "type":
        columns[-1] = (columns[-1][0], "DOUBLE")
    elif damage == "order":
        columns.reverse()
    elif damage == "width":
        columns.pop()
    else:
        columns.clear()
        with pytest.raises(ValueError):
            bench.compare(node)
        assert not any(key == "exact_oracle" for key, _ in calls)
        return
    assert bench.compare(node)["comparison_status"] == "SCHEMA_MISMATCH"
    assert not any(key in {"oracle_input_compare", "exact_oracle"} for key, _ in calls)


@pytest.mark.parametrize("platform", ["odps"])
@pytest.mark.parametrize("side", ["inc", "full"])
def test_approximate_original_upstream_must_remain_available_during_oracle_read(platform, side):
    bench, node, upstream, relations, _, _ = selection_comparison(platform, APPROXIMATE_CASE)
    relations.pop(bench.maps[side][upstream])
    with pytest.raises(KeyError):
        bench.compare(node)
