# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations
import os
from pathlib import Path
"""真实子进程管道上的协议 fake + 独立业务 oracle；不冒充最终 Java 算法验收。"""
import copy
import hashlib
import json
import subprocess
import sys
from datetime import date, timedelta
import pytest
from ivmark.data import java as local, codec as direct, schema
from ivmark.data.config import DataConfig
from ivmark.data.delta import PlanningError, _operation_contract, _request, plan_delta
from ivmark.data.model import CHANNELS, ENTITY_KEYS, FK_NULL_SCD, SCD_TABLES, DeltaPlan, Operation, canonical, digest, references, reference_version_fields, snapshot_id, workload_summary
from ivmark.data.verify import VerificationError, _foreign_key_errors, apply_reference, preflight, temporal_diagnostics, verify_snapshot
from test_data_schema import native_mask

JAR = Path(os.environ.get("GENERATOR_ADAPTER_JAR", str(Path(__file__).resolve().parents[1] / "generator/target/ivmark-generator-1.0.0-SNAPSHOT-jar-with-dependencies.jar")))
_TEST_JARS = {}

def _data_config(raw, *, jar):
    result = DataConfig.from_dict(raw)
    _TEST_JARS[id(result)] = (result, str(jar))
    return result

def _jar(config):
    return getattr(config, "jar", None) or _TEST_JARS.get(id(config), (config, str(JAR)))[1]

@pytest.fixture
def baseline():
    specs = schema.table_specs()
    state = {t: [] for t in specs}
    sequence = 0

    def row(table, **values):
        nonlocal sequence
        sequence += 1
        result = {c['name']: None for c in specs[table]['columns']}
        if 'batch_id' in result:
            result.update(batch_id=0, source_sequence=sequence, op_type='I', gmt_create='2003-03-31T23:59:59', gmt_modified='2003-03-31T23:59:59', source_null_mask=native_mask(values.get('source_domain', specs[table].get('generator'))))
        if table in SCD_TABLES:
            result.update(source_version=1, effective_from_raw='2003-01-01', source_valid_to_raw=None)
        if 'wholesale_cost' in result:
            result.update(wholesale_cost='2.00', list_price='20.00', tax_percentage='0.10')
        result.update(values)
        for (column, target, _, _) in references(table, result):
            if target in SCD_TABLES:
                for field in reference_version_fields(column, target):
                    if field in result:
                        result[field] = 1
        return schema.validate_row(table, result)

    def e2(table, **values):
        value = row(table, snapshot_id='pending', **values)
        fields = [[c['name'], c['type'], value[c['name']]] for c in sorted(specs[table]['columns'], key=lambda c: c['name']) if c['name'] not in {'snapshot_id', 'gmt_create', 'gmt_modified', 'batch_id', 'source_sequence', 'op_type', 'source_null_mask'}]
        value['snapshot_id'] = hashlib.sha256(json.dumps([table, fields], ensure_ascii=False, separators=(',', ':'), sort_keys=True).encode()).hexdigest()
        if not any((r['snapshot_id'] == value['snapshot_id'] for r in state[table])):
            state[table].append(value)
        return value['snapshot_id']
    category = e2('s_category', source_domain='ITEM', category_id=1, category_name='Food')
    cls = e2('s_class', source_domain='ITEM', category_ref=category, class_id=2, class_name='Fruit')
    brand = e2('s_brand', source_domain='ITEM', class_ref=cls, brand_id=3, brand_name='Orchard')
    manufacturer = e2('s_manufacturer', source_domain='ITEM', manufacturer_id=4, manufacturer_name='Growers')
    for i in range(1, 11):
        for (table, key) in ENTITY_KEYS.items():
            values = {key: table[2:].replace('customer_address', 'address').upper() + str(i)}
            if table == 's_item':
                values.update(item_list_price='20.00', item_wholesale_cost='2.00', item_item_description='苹果', product_ref=e2('s_product', source_domain='ITEM', item_id=values[key], source_version=1, product_name='Apple', category_ref=category, class_ref=cls, brand_ref=brand, manufacturer_ref=manufacturer))
            elif table in ('s_store', 's_call_center', 's_web_site'):
                domain = table[2:].upper()
                values['market_ref'] = e2('s_market', source_domain=domain, market_id=i, market_class='Retail', market_description='Local', market_manager='Manager')
                if 'division_ref' in {c['name'] for c in specs[table]['columns']}:
                    values['division_ref'] = e2('s_division', source_domain=domain, division_id=i, division_name='North')
                values['company_ref'] = e2('s_company', source_domain=domain, company_id=i, company_name='Company')
                values.update({'s_store': {'stor_employees': 10, 'stor_name': 'Store'}, 's_call_center': {'call_center_employees': 20, 'call_center_name': 'Center'}, 's_web_site': {'wsit_site_name': 'Site'}}[table])
            elif table == 's_web_page':
                values.update(wpag_char_cnt=100, wpag_url='https://example.org', customer_id='CUSTOMER1')
            elif table == 's_customer':
                values.update(cust_purch_est='10.00', cust_last_name='Li', current_address_id='ADDRESS1')
            elif table == 's_customer_address':
                values.update(cadr_street_number=20, cadr_city='Hangzhou')
            elif table == 's_promotion':
                values.update(prom_cost='100.00', prom_promotion_name='Spring', item_id='ITEM1', prom_start_date='2003-01-01')
            elif table == 's_warehouse':
                values.update(wrhs_warehouse_sq_ft=1000, wrhs_warehouse_desc='Warehouse')
            state[table].append(row(table, **values))
        state['s_catalog_page'].append(row('s_catalog_page', cpag_catalog_number=i, cpag_catalog_page_number=i, cpag_id='PAGE' + str(i), cpag_description='Catalog', cpag_department='Retail'))
    state['reason'].append(row('reason', r_reason_sk=1, r_reason_id='REASON1', r_reason_desc='Damaged'))
    state['ship_mode'].append(row('ship_mode', sm_ship_mode_sk=1, sm_ship_mode_id='SHIP1'))
    state['s_zip_to_gmt'].append(row('s_zip_to_gmt', zipg_zip='31000', zipg_gmt_offset=8, source_sequence=31001))
    for (group, c) in CHANNELS.items():
        for number in range(1, 11):
            values = {c.head_id: number, c.date_column: '2003-03-30', c.time_column: 3600}
            if group == 'store_orders':
                values.update(purc_store_id='STORE1', purc_customer_id='CUSTOMER1')
            else:
                values.update({c.head_prefix + '_bill_customer_id': 'CUSTOMER1', c.head_prefix + '_ship_customer_id': 'CUSTOMER1'})
                if group == 'catalog_orders':
                    values['cord_call_center_id'] = 'CALL_CENTER1'
            state[c.head].append(row(c.head, **values))
            for line_number in (1, 3):
                p = c.line_prefix
                values = {c.line_id: number, p + '_line_number': line_number, p + '_item_id': 'ITEM1', p + '_promotion_id': 'PROMOTION1', p + '_quantity': 10, c.price_column: '10.00', p + '_coupon_amt': '5.00'}
                if group != 'store_orders':
                    values.update({p + '_warehouse_id': 'WAREHOUSE1', p + '_ship_date': '2003-03-31', p + '_ship_cost': '2.00', 'ship_mode_id': 'SHIP1'})
                if group == 'catalog_orders':
                    values.update(clin_catalog_number=1, clin_catalog_page_number=1)
                if group == 'web_orders':
                    values.update(wlin_web_page_id='WEB_PAGE1', web_site_id='WEB_SITE1')
                state[c.line].append(row(c.line, **values))
            if number <= 5:
                p = c.return_prefix
                values = {c.return_id: str(number) if group == 'store_orders' else number, p + '_line_number': 1, p + '_item_id': 'ITEM1', p + '_return_qty': 2, p + '_return_date': '2003-03-31', p + '_return_time': '02:00:00', p + '_return_amt': '20.00', p + '_return_tax': '2.00', p + '_return_fee': '0.50', p + '_return_ship_cost': '1.00', p + '_refunded_cash': '10.00', p + '_reversed_charge': '5.00', p + '_reason_id': 'REASON1'}
                credit = {'store_orders': 'store_credit', 'catalog_orders': 'merchant_credit', 'web_orders': 'account_credit'}[group]
                values[p + '_' + credit] = '5.00'
                if group == 'catalog_orders':
                    values['cret_call_center_id'] = 'CALL_CENTER1'
                elif group == 'web_orders':
                    values.update(web_page_id='WEB_PAGE1', wret_web_site_id='WEB_SITE1')
                state[c.returns].append(row(c.returns, **values))
    for i in range(1, 11):
        state['s_inventory'].append(row('s_inventory', invn_warehouse_id='WAREHOUSE1', invn_item_id='ITEM' + str(i), invn_date='2003-03-31', invn_qty_on_hand=50))
    for offset in range(151):
        day = date(2003, 1, 1) + timedelta(days=offset)
        state['date_dim'].append(row('date_dim', d_date_sk=day.toordinal() + 1721425, d_date_id=day.isoformat(), d_date=day.isoformat()))
    for second in [hour * 3600 + offset for hour in range(6) for offset in range(12)] + [86399]:
        state['time_dim'].append(row('time_dim', t_time_sk=second, t_time_id='TIME' + str(second)))
    assert verify_snapshot(state) == []
    return state

def config(groups=None, profile='C-etl', size=1, **options):
    return DataConfig.from_dict({'version': 'benchmark-data-v1', 'scale': 1, 'example': 10, 'cdc': {'groups': groups or list(CHANNELS), 'profile': profile, 'delta_size': 'custom', 'delta_sizes': {'custom': size}, **options}})

def counts(cfg, n=10):
    return {g: n for g in cfg.groups}

@pytest.fixture
def protocol(monkeypatch, baseline):
    """只替换 JVM 可执行程序及构件入口；真实执行父进程 adapter、管道、schema 和 oracle。"""
    cfg = config(['customer'], 'update', size='0.1', profiles={'update': [0, 1, 0]})
    old = baseline['s_customer'][0]
    after = {**old, 'cust_last_name': 'Wang', 'batch_id': 1, 'op_type': 'U', 'source_sequence': 100000, 'gmt_modified': '2003-04-01T00:00:00'}
    op = Operation('s_customer', schema.row_key('s_customer', old), old, after)
    expected_state = {t: sorted(rows, key=lambda row: schema.row_key(t, row)) for (t, rows) in baseline.items()}
    expected = {'config': cfg.to_dict(), 'state': expected_state, 'baseline_counts': counts(cfg), 'batch_id': 1, 'config_fingerprint': cfg.fingerprint()}
    response = DeltaPlan([op], {'customer': {'I': 0, 'U': 1, 'D': 0}}, 1, cfg.fingerprint(), digest(expected_state), counts(cfg), cfg.window(1).to_dict()).to_dict()
    fixture = {'config': cfg, 'response': response, 'calls': [], 'expected': expected, 'stderr': '', 'returncode': 0, 'raw': None}
    fixture['response']['generator'] = local.GENERATOR
    fixture['parent'] = copy.deepcopy(baseline)
    monkeypatch.setattr(local, '_checked_artifact', lambda c, j, b=0: ('protocol.jar', {'history_business_counts': fixture['response']['baseline_counts'], 'logical_counts': fixture['response']['logical_counts']}, {'hash': 'fixture'}))
    monkeypatch.setattr(local, '_inspect', lambda c, j: ('protocol.jar', {}, {'hash': 'fixture'}))

    def snapshot(c, j, b):
        if b == 0:
            return copy.deepcopy(fixture['parent'])
        return apply_reference(fixture['parent'], [Operation.from_dict(op) for op in fixture['response']['operations']])
    monkeypatch.setattr(local, 'local_snapshot', snapshot)
    original = subprocess.Popen
    current = {}

    def execute(path, c, action, batch, *, table=None):
        current.update(config=c, table=table, batch=batch)
        return local._execute_java(['java', '-cp', str(path), 'com.aliyun.odps.ivmark.engine.DataGenerator', action, '--input', '-'], input_bytes=canonical(direct.request(c, action, batch, table=table)).encode())
    monkeypatch.setattr(local, '_run_direct', execute)

    def process(argv, **kwargs):
        (table, batch) = (current['table'], current['batch'])
        fixture['calls'].append(argv)
        assert argv == ['java', '-cp', 'protocol.jar', 'com.aliyun.odps.ivmark.engine.DataGenerator', 'delta', '--input', '-']
        assert kwargs['shell'] is False and kwargs['stdin'] == subprocess.PIPE
        assert not any((k in kwargs['env'] for k in ('JAVA_TOOL_OPTIONS', 'JDK_JAVA_OPTIONS', '_JAVA_OPTIONS', 'odps_stage_reducer_id', 'CLASSPATH')))
        ops = [op for op in fixture['response']['operations'] if op['table'] == table]
        output = ''.join((wire(table, op['after'] or op['before'], 'I' if op['before'] is None else 'D' if op['after'] is None else 'U') for op in ops))
        if fixture['raw'] is not None and table == 's_customer':
            output = fixture['raw']
        packet = direct.request(current['config'], 'delta', batch, table=table)
        receipt = direct.completion(packet, len(ops))
        stderr = fixture['stderr'] or canonical(receipt)
        script = "import sys,json,hashlib; data=sys.stdin.buffer.read(); assert hashlib.sha256(data).hexdigest()==sys.argv[1]; assert set(json.loads(data))=={'version','config','action','batch_id','table','shards','shard','mechanisms','framing'}; sys.stdout.write(sys.argv[2]); sys.stderr.write(sys.argv[3]); sys.exit(int(sys.argv[4]))"
        packet = direct.request(current['config'], 'delta', batch, table=table)
        return original([sys.executable, '-c', script, digest(packet), output, stderr, str(fixture['returncode'])], **kwargs)
    monkeypatch.setattr(subprocess, 'Popen', process)
    return fixture

def wire(table, row, kind):
    return '|'.join([kind] + [direct._encode_field(row[c['name']]) for c in schema._spec(table)['columns']]) + '|\n'

def test_adapter_stdin_full_snapshot_freeze_and_readonly(baseline, protocol, monkeypatch):
    cfg = protocol['config']
    monkeypatch.setenv('JAVA_TOOL_OPTIONS', 'must-not-inherit')
    original = canonical(baseline)
    plan = plan_delta(cfg, baseline, counts(cfg), 1, _jar(cfg))
    assert plan.to_dict() == protocol['response']
    assert plan.generator == 'generator-v6'
    assert canonical(baseline) == original and len(protocol['calls']) == 36
    before = (plan.to_dict(), plan.plan_id, [op.op_id for op in plan.operations], cfg.to_dict())
    summary = plan.workload_summary(cfg)
    assert summary['statistics_source'] == 'recomputed_from_verified_plan'
    assert summary['denominator'] == 'frozen_baseline_business_group_count'
    assert summary['calibration'] == 'synthetic_controlled' and (not summary['production_calibrated'])
    assert summary['groups']['customer']['logical_counts'] == {'I': 0, 'U': 1, 'D': 0}
    summary['groups']['customer']['budget']['logical_counts']['U'] = 999
    assert plan.workload_summary(cfg)['groups']['customer']['budget']['logical_counts']['U'] == 1
    assert (plan.to_dict(), plan.plan_id, [op.op_id for op in plan.operations], cfg.to_dict()) == before
    assert canonical(baseline) == original
    with pytest.raises(TypeError):
        plan.operations.append(plan.operations[0])
    with pytest.raises(TypeError):
        plan.operations[0].after['cust_last_name'] = 'changed'
    with pytest.raises(TypeError):
        plan.window['start'] = 'changed'
    exported = plan.to_dict()
    exported['operations'][0]['after']['cust_last_name'] = 'changed'
    assert plan.to_dict() == protocol['response']
    merged = preflight(baseline, plan.operations)
    assert apply_reference(merged, plan.operations) == merged

def test_adapter_order_independence(baseline, protocol):
    cfg = protocol['config']
    first = plan_delta(cfg, baseline, counts(cfg), 1, _jar(cfg))
    reordered = {t: list(reversed(rows)) for (t, rows) in reversed(list(baseline.items()))}
    assert plan_delta(cfg, reordered, counts(cfg), 1, _jar(cfg)).plan_id == first.plan_id

@pytest.mark.parametrize('field,value', [('baseline_counts', {'customer': 11}), ('logical_counts', {'customer': {'I': 0, 'U': True, 'D': 0}}), ('logical_counts', {'customer': {'I': 0, 'U': 2, 'D': 0}}), ('operations', [])])
def test_adapter_rejects_forged_contract(baseline, protocol, field, value):
    protocol['response'][field] = value
    original = canonical(baseline)
    with pytest.raises(PlanningError):
        plan_delta(protocol['config'], baseline, counts(protocol['config']), 1, _jar(protocol['config']))
    assert canonical(baseline) == original

@pytest.mark.parametrize('field,value', [('batch_id', 0), ('source_sequence', True), ('gmt_modified', '2003-04-02T00:00:00'), ('gmt_create', '2003-04-01T00:00:00'), ('op_type', 'I'), ('cust_purch_est', '10.0'), ('cust_purch_est', 10.0), ('current_address_id', 'MISSING'), ('source_null_mask', '{}')])
def test_adapter_never_repairs_afterimage(baseline, protocol, field, value):
    protocol['response']['operations'][0]['after'][field] = value
    response = canonical(protocol['response'])
    with pytest.raises(PlanningError):
        plan_delta(protocol['config'], baseline, counts(protocol['config']), 1, _jar(protocol['config']))
    assert canonical(protocol['response']) == response

def test_adapter_before_must_match_not_replay_after_state(baseline, protocol):
    baseline['s_customer'][0]['cust_last_name'] = 'not committed'
    with pytest.raises(PlanningError, match='PARENT_SNAPSHOT_MISMATCH'):
        plan_delta(protocol['config'], baseline, counts(protocol['config']), 1, _jar(protocol['config']))
    assert not protocol['calls']

def test_adapter_checks_actual_budget_not_only_declared_counts(baseline, protocol):
    protocol['response']['operations'] = []
    protocol['response']['physical_counts'] = {}
    with pytest.raises(PlanningError, match='逻辑计数'):
        plan_delta(protocol['config'], baseline, counts(protocol['config']), 1, _jar(protocol['config']))

@pytest.mark.parametrize('raw', ['', 'null', '[]', '{}{}', '{"operations":[],"operations":[]}', '{"operations":NaN}', '{"operations":Infinity}'])
def test_adapter_rejects_invalid_single_json(baseline, protocol, raw):
    protocol['raw'] = raw
    with pytest.raises(PlanningError):
        plan_delta(protocol['config'], baseline, counts(protocol['config']), 1, _jar(protocol['config']))

def test_adapter_java_failure_preserves_evidence_no_fallback(baseline, protocol):
    protocol.update(returncode=3, stderr='Unresolved certified PMF comparison; no approximation permitted')
    with pytest.raises(PlanningError, match='Unresolved certified PMF comparison') as caught:
        plan_delta(protocol['config'], baseline, counts(protocol['config']), 1, _jar(protocol['config']))
    assert caught.value.diagnostics['returncode'] == 3
    assert len(protocol['calls']) == 1

def test_adapter_artifact_change_rejected(baseline, protocol, monkeypatch):
    monkeypatch.setattr(local, '_inspect', lambda c, j: ('protocol.jar', {}, {'hash': 'changed'}))
    with pytest.raises(PlanningError, match='ARTIFACT_CHANGED'):
        plan_delta(protocol['config'], baseline, counts(protocol['config']), 1, _jar(protocol['config']))

def test_adapter_input_output_limits(baseline, protocol, monkeypatch):
    cfg = protocol['config']
    monkeypatch.setattr(local, 'MAX_INPUT_BYTES', 10)
    with pytest.raises(PlanningError, match='LOCAL_INPUT_LIMIT'):
        plan_delta(cfg, baseline, counts(cfg), 1, _jar(cfg))
    assert not protocol['calls']
    monkeypatch.setattr(local, 'MAX_INPUT_BYTES', 128 * 1024 * 1024)
    monkeypatch.setattr(local, 'MAX_OUTPUT_BYTES', 10)
    with pytest.raises(PlanningError, match='LOCAL_OUTPUT_LIMIT'):
        plan_delta(cfg, baseline, counts(cfg), 1, _jar(cfg))

def test_adapter_empty_missing_or_future_state_rejected_before_process(baseline, protocol):
    cfg = protocol['config']
    for state in ({}, {t: [] for t in baseline}, {t: rows for (t, rows) in baseline.items() if t != 'income_band'}):
        with pytest.raises(PlanningError):
            plan_delta(cfg, state, counts(cfg), 1, _jar(cfg))
    baseline['s_customer'][0]['batch_id'] = 1
    with pytest.raises(PlanningError, match='冻结计划'):
        plan_delta(cfg, baseline, counts(cfg), 1, _jar(cfg))
    assert not protocol['calls']

def test_adapter_zero_budget_still_calls_java(baseline, protocol):
    cfg = config(['customer'], size='0.001')
    protocol['expected']['config'] = cfg.to_dict()
    protocol['expected']['config_fingerprint'] = cfg.fingerprint()
    protocol['response'].update(operations=[], physical_counts={}, config_fingerprint=cfg.fingerprint(), logical_counts={'customer': {'I': 0, 'U': 0, 'D': 0}})
    assert not plan_delta(cfg, baseline, counts(cfg), 1, _jar(cfg)).operations
    assert len(protocol['calls']) == 36

def set_protocol(protocol, cfg, state, operations):
    expected_state = {t: sorted(rows, key=lambda row: schema.row_key(t, row)) for (t, rows) in state.items()}
    protocol['expected'] = {'config': cfg.to_dict(), 'state': expected_state, 'baseline_counts': counts(cfg), 'batch_id': 1, 'config_fingerprint': cfg.fingerprint()}
    protocol['parent'] = copy.deepcopy(state)
    protocol['response'] = DeltaPlan(operations, {g: cfg.budget(g, 10, 1).logical_counts for g in cfg.groups}, 1, cfg.fingerprint(), digest(expected_state), counts(cfg), cfg.window(1).to_dict(), generator=local.GENERATOR).to_dict()

@pytest.mark.parametrize('group', [*CHANNELS, 'store_returns', 'catalog_returns', 'web_returns', 'inventory'])
def test_adapter_requires_whole_static_window_before_java(baseline, protocol, group):
    cfg = config([group], size='0.1')
    set_protocol(protocol, cfg, baseline, [])
    baseline['date_dim'] = [r for r in baseline['date_dim'] if r['d_date'] != '2003-03-25']
    assert verify_snapshot(baseline, temporal=False) == []
    with pytest.raises(PlanningError, match='PARENT_SNAPSHOT_MISMATCH'):
        plan_delta(cfg, baseline, counts(cfg), 1, _jar(cfg))
    assert not protocol['calls']

@pytest.mark.parametrize('group', [*CHANNELS, 'store_returns', 'catalog_returns', 'web_returns', 'inventory'])
def test_adapter_zero_fact_budget_does_not_require_unused_dates(baseline, protocol, group):
    cfg = config([group], size='0.001')
    baseline['date_dim'] = [r for r in baseline['date_dim'] if r['d_date'] != '2003-03-25']
    set_protocol(protocol, cfg, baseline, [])
    assert not plan_delta(cfg, baseline, counts(cfg), 1, _jar(cfg)).operations
    assert len(protocol['calls']) == 36

@pytest.mark.parametrize('group', ['item', 'store', 'call_center', 'web_site', 'web_page', 'customer', 'customer_address', 'warehouse', 'catalog_page', 'promotion'])
def test_entity_request_does_not_require_unused_fact_dates(baseline, group):
    baseline['date_dim'] = [r for r in baseline['date_dim'] if r['d_date'] != '2003-03-25']
    cfg = config([group], profile='C-append')
    before = canonical(baseline)
    assert _request(cfg, baseline, counts(cfg), 1)
    assert canonical(baseline) == before

def test_entity_only_state_and_zero_fact_counts_do_not_require_date_domain(baseline):
    state = {table: [] for table in baseline}
    state['s_warehouse'] = baseline['s_warehouse']
    cfg = config(['warehouse', 'store_orders', 'store_returns', 'inventory'], profile='C-append')
    frozen = {group: 10 if group == 'warehouse' else 0 for group in cfg.groups}
    assert verify_snapshot(state, temporal=False) == []
    assert _request(cfg, state, frozen, 1)['date_dim'] == []
    frozen['inventory'] = 1
    assert _request(cfg, state, frozen, 1)['date_dim'] == []

def test_date_gate_uses_current_scheduled_budget(baseline):
    cfg = config(['store_orders'], size='0.001', delta_sizes={'custom': '0.001', 'full': 1}, schedule={'2': {'delta_size': 'full'}})
    baseline['date_dim'] = [r for r in baseline['date_dim'] if r['d_date'] != '2003-04-01']
    assert _request(cfg, baseline, counts(cfg), 1)
    assert _request(cfg, baseline, counts(cfg), 2)
    assert cfg.budget('store_orders', 10, 1).total == 0
    assert cfg.budget('store_orders', 10, 2).total == 10

def test_entity_specific_afterimage_date_still_requires_preflight_fk(baseline, protocol):
    cfg = protocol['config']
    baseline['date_dim'] = [r for r in baseline['date_dim'] if r['d_date'] != '2003-03-25']
    row = protocol['response']['operations'][0]
    row['after']['cust_first_purchase_date'] = '2003-03-25'
    set_protocol(protocol, cfg, baseline, [Operation.from_dict(row)])
    with pytest.raises(PlanningError, match='cust_first_purchase_date 孤儿日期/时钟引用'):
        plan_delta(cfg, baseline, counts(cfg), 1, _jar(cfg))
    assert len(protocol['calls']) == 36

@pytest.mark.parametrize('clock,accepted', [('00:00:00', True), ('01:00:00', False), (None, True)])
def test_adapter_return_hour_window_uses_business_seconds(baseline, protocol, clock, accepted):
    cfg = config(['store_returns'], size='0.1', round_granularity='hour')
    row = {**baseline['s_store_returns'][0], 'sret_purchase_id': '6', 'sret_return_date': '2003-04-01', 'sret_return_time': clock, 'batch_id': 1, 'source_sequence': 100000, 'gmt_create': '2003-04-01T00:00:00', 'gmt_modified': '2003-04-01T00:00:00'}
    op = Operation('s_store_returns', schema.row_key('s_store_returns', row), None, row)
    set_protocol(protocol, cfg, baseline, [op])
    if accepted:
        assert plan_delta(cfg, baseline, counts(cfg), 1, _jar(cfg)).physical_counts['s_store_returns']['I'] == 1
    else:
        with pytest.raises(PlanningError, match='退货业务时点'):
            plan_delta(cfg, baseline, counts(cfg), 1, _jar(cfg))

@pytest.mark.parametrize('kind,accepted', [('U', True), ('I', False)])
def test_adapter_scd_logical_kind_matches_existing_business_key(baseline, protocol, kind, accepted):
    cfg = config(['web_page'], profile='change', size='0.1', profiles={'change': [0, 1, 0] if kind == 'U' else [1, 0, 0]})
    row = {**baseline['s_web_page'][0], 'source_version': 2, 'wpag_char_cnt': 101, 'op_type': kind, 'batch_id': 1, 'source_sequence': 100000, 'gmt_create': '2003-04-01T00:00:00', 'gmt_modified': '2003-04-01T00:00:00', 'effective_from_raw': '2003-04-01T00:00:00'}
    op = Operation('s_web_page', schema.row_key('s_web_page', row), None, row)
    set_protocol(protocol, cfg, baseline, [op])
    if accepted:
        assert plan_delta(cfg, baseline, counts(cfg), 1, _jar(cfg)).logical_counts['web_page']['U'] == 1
    else:
        with pytest.raises(PlanningError, match='SCD 逻辑操作'):
            plan_delta(cfg, baseline, counts(cfg), 1, _jar(cfg))

def test_adapter_rejects_unbudgeted_line_on_another_order(baseline, protocol):
    cfg = config(['store_orders'], profile='update', size='0.1', profiles={'update': [0, 1, 0]})
    head = baseline['s_purchase'][0]
    line = baseline['s_purchase_lineitem'][2]
    after_head = {**head, 'batch_id': 1, 'op_type': 'U', 'source_sequence': 100000, 'gmt_modified': '2003-04-01T00:00:00'}
    after_line = {**line, 'plin_coupon_amt': '4.00', 'batch_id': 1, 'op_type': 'U', 'source_sequence': 100001, 'gmt_modified': '2003-04-01T00:00:00'}
    ops = [Operation('s_purchase', schema.row_key('s_purchase', head), head, after_head), Operation('s_purchase_lineitem', schema.row_key('s_purchase_lineitem', line), line, after_line)]
    set_protocol(protocol, cfg, baseline, ops)
    with pytest.raises(PlanningError, match='预算内父订单'):
        plan_delta(cfg, baseline, counts(cfg), 1, _jar(cfg))

def test_process_duplex_is_bounded_without_deadlock():
    payload = b'x' * (256 * 1024)
    script = "import sys; sys.stdout.write('y'*262144); sys.stdout.flush(); assert len(sys.stdin.buffer.read())==262144"
    (stdout, stderr) = local._execute_java([sys.executable, '-c', script], input_bytes=payload)
    assert stdout == 'y' * len(payload) and (not stderr)

def test_process_timeout_kills_and_reaps_child(monkeypatch):
    original = subprocess.Popen
    children = []

    def observed(*args, **kwargs):
        child = original(*args, **kwargs)
        children.append(child)
        return child
    monkeypatch.setattr(subprocess, 'Popen', observed)
    monkeypatch.setattr(local, 'JAVA_TIMEOUT', 0.1)
    with pytest.raises(local.HistoryError, match='JAVA_TIMEOUT'):
        local._execute_java([sys.executable, '-c', 'import time; time.sleep(10)'], input_bytes=b'{}')
    assert children[0].poll() is not None
    assert children[0].stdin.closed and children[0].stdout.closed and children[0].stderr.closed

def test_oracle_all_scd_composites_reject_partial_null_and_cross_product():
    declarations = [fk for fk in schema.explicit_foreign_keys() if fk['null_policy'] == FK_NULL_SCD]
    assert len(declarations) == 16
    for fk in declarations:
        (a, b) = fk['columns']
        (x, y) = fk['target_columns']
        target = [{x: 'ITEM1', y: 1}, {x: 'ITEM2', y: 2}]
        for (values, error) in [(('ITEM1', 1), None), ((None, None), None), ((None, 1), 'ODS_SCD_PARTIAL_REFERENCE'), (('ITEM1', None), 'ODS_SCD_PARTIAL_REFERENCE'), (('ITEM1', 2), '孤儿引用')]:
            state = {fk['source_table']: [{a: values[0], b: values[1]}], fk['target_table']: target}
            original = canonical(state)
            errors = _foreign_key_errors(state, [fk])
            assert any((error in e for e in errors)) if error else not errors, (fk, values, errors)
            assert canonical(state) == original

@pytest.mark.parametrize('column', ['plin_item_id', 'source_item_version'])
def test_oracle_partial_scd_null_fails_with_temporal_disabled(baseline, column):
    baseline['s_purchase_lineitem'][0][column] = None
    with pytest.raises(VerificationError, match='ODS_SCD_PARTIAL_REFERENCE'):
        verify_snapshot(baseline, temporal=False, raise_on_error=True)

@pytest.mark.parametrize('column', ['clin_catalog_number', 'clin_catalog_page_number'])
def test_oracle_non_scd_partial_null_is_no_reference(baseline, column):
    baseline['s_catalog_order_lineitem'][0][column] = None
    assert verify_snapshot(baseline, temporal=False) == []

@pytest.mark.parametrize('field,value', [('version', 'named-v1'), ('version', 'unknown'), ('table', 'ITEM'), ('bits', True), ('bits', str(2 ** 64)), ('bits', '-1'), ('first_column_number', True), ('null_columns', ['c_birth_day.date']), ('null_columns', ['c_salutation', 'c_salutation']), ('null_columns', [1])])
def test_oracle_native_mask_does_not_accept_typed_or_malformed_mask(baseline, field, value):
    row = baseline['s_customer'][0]
    mask = json.loads(row['source_null_mask'])
    mask[field] = value
    row['source_null_mask'] = json.dumps(mask)
    with pytest.raises(VerificationError, match='source_null_mask'):
        apply_reference(baseline, [])

@pytest.mark.parametrize('field', ['version', 'table', 'bits', 'first_column_number', 'null_columns'])
def test_oracle_native_mask_requires_all_five_fields(baseline, field):
    row = baseline['s_customer'][0]
    mask = json.loads(row['source_null_mask'])
    del mask[field]
    row['source_null_mask'] = json.dumps(mask)
    with pytest.raises(VerificationError, match='source_null_mask'):
        apply_reference(baseline, [])

@pytest.mark.parametrize('field,value', [('version', 'named-v1'), ('table', 'CUSTOMER_ADDRESS'), ('bits', '1'), ('bits', 0), ('bits', '00'), ('first_column_number', 1), ('first_column_number', False), ('null_columns', ['ca_address_zip']), ('extra', True)])
def test_oracle_zip_only_accepts_fixed_native_mask(baseline, field, value):
    row = baseline['s_zip_to_gmt'][0]
    mask = json.loads(row['source_null_mask'])
    assert mask == {'version': 'named-native-v3', 'table': 'S_ZIPG', 'bits': '0', 'first_column_number': 0, 'null_columns': []}
    mask[field] = value
    row['source_null_mask'] = json.dumps(mask)
    original = canonical(baseline)
    with pytest.raises(VerificationError, match='source_null_mask'):
        apply_reference(baseline, [])
    assert canonical(baseline) == original

def test_oracle_zip_mask_exception_cannot_leak_to_other_domains(baseline):
    baseline['s_customer'][0]['source_null_mask'] = native_mask('S_ZIPG')
    with pytest.raises(VerificationError, match='source_null_mask'):
        apply_reference(baseline, [])
    with pytest.raises(AssertionError, match='没有随机列'):
        native_mask('S_ZIPG', ['ca_address_zip'])

@pytest.mark.parametrize('conflicting', [False, True])
def test_oracle_duplicate_zip_is_rejected_even_with_independent_addresses(baseline, conflicting):
    row = copy.deepcopy(baseline['s_zip_to_gmt'][0])
    if conflicting:
        row['zipg_gmt_offset'] += 1
    baseline['s_zip_to_gmt'].append(row)
    original = canonical(baseline)
    with pytest.raises(VerificationError, match='重复 PK: s_zip_to_gmt'):
        apply_reference(baseline, [])
    assert any(('重复 PK: s_zip_to_gmt' in error for error in verify_snapshot(baseline, temporal=False)))
    assert canonical(baseline) == original

def test_oracle_address_zip_and_gmt_are_independent_and_lossless(baseline):
    (first, second) = baseline['s_customer_address'][:2]
    first.update(cadr_zip='31000', gmt_offset='-5.00')
    second.update(cadr_zip='31000', gmt_offset='-8.00')
    original = canonical(baseline)
    assert verify_snapshot(baseline, temporal=False) == []
    normalized = apply_reference(baseline, [])
    assert first in normalized['s_customer_address'] and second in normalized['s_customer_address']
    assert normalized['s_zip_to_gmt'] == baseline['s_zip_to_gmt']
    assert canonical(baseline) == original

def test_oracle_snapshot_collision_remains_rejected(baseline):
    row = {**baseline['s_category'][0], 'category_name': 'conflicting payload'}
    baseline['s_category'].append(row)
    original = canonical(baseline)
    with pytest.raises(VerificationError, match='重复 PK: s_category'):
        apply_reference(baseline, [])
    errors = verify_snapshot(baseline, temporal=False)
    assert any(('E2 属性哈希' in error for error in errors))
    assert canonical(baseline) == original

def test_oracle_native_mask_is_preserved_not_used_to_hide_orphans(baseline):
    row = baseline['s_customer'][0]
    row['source_null_mask'] = native_mask('CUSTOMER', ['c_current_addr_sk'])
    assert json.loads(row['source_null_mask'])['bits'] == '16'
    normalized = apply_reference(baseline, [])
    actual = next((r for r in normalized['s_customer'] if r['cust_customer_id'] == row['cust_customer_id']))
    assert actual['source_null_mask'] == row['source_null_mask']
    assert actual['current_address_id'] == 'ADDRESS1'
    row['current_address_id'] = 'MISSING'
    assert any(('孤儿引用' in e for e in verify_snapshot(baseline, temporal=False)))

def test_oracle_independently_detects_business_corruption(baseline):
    returned = baseline['s_store_returns'][0]
    (returned['sret_return_amt'], returned['sret_return_qty']) = ('0.01', 999)
    errors = verify_snapshot(baseline)
    assert any(('退货数量超限' in e for e in errors))
    assert any(('退货金额' in e for e in errors))
    assert any(('退款支付' in e for e in errors))
    baseline['s_purchase'] = []
    assert any(('孤儿订单行' in e for e in verify_snapshot(baseline)))

def test_oracle_incomplete_delete_and_scd_overwrite_fail(baseline):
    head = baseline['s_purchase'][0]
    with pytest.raises(VerificationError, match='孤儿订单行'):
        preflight(baseline, [Operation('s_purchase', schema.row_key('s_purchase', head), head, None)])
    old = baseline['s_store'][0]
    with pytest.raises(VerificationError, match='不能覆盖'):
        apply_reference(baseline, [Operation('s_store', schema.row_key('s_store', old), old, {**old, 'stor_name': 'changed'})])

def test_oracle_temporal_and_structural_are_separate(baseline):
    for row in baseline['s_store']:
        row['source_valid_to_raw'] = '2003-01-10'
    assert verify_snapshot(baseline, temporal=False) == []
    assert temporal_diagnostics(baseline)['status'] == 'BLOCKED'
    baseline['s_purchase'][0]['purc_customer_id'] = 'MISSING'
    assert any(('孤儿引用' in e for e in verify_snapshot(baseline, temporal=False)))

@pytest.mark.parametrize('table', ['date_dim', 'time_dim', 's_zip_to_gmt', 'reason'])
def test_oracle_static_tables_cannot_be_deleted(baseline, table):
    old = baseline[table][0]
    with pytest.raises(VerificationError, match='静态表不能增量补录'):
        apply_reference(baseline, [Operation(table, schema.row_key(table, old), old, None)])

def test_oracle_e2_hash_and_explicit_version_not_self_proved(baseline):
    baseline['s_category'][0]['category_name'] = 'tampered'
    baseline['s_purchase_lineitem'][0]['source_item_version'] = 99
    errors = verify_snapshot(baseline, temporal=False)
    assert any(('E2 属性哈希' in e for e in errors))
    assert any(('历史版本不存在' in e for e in errors))

def append_test_version(state, table, *, entity=0, start='2003-03-20', kind='U'):
    """手工历史，不调用规划器/Java 的版本选择或金额重算。"""
    identity = state[table][entity][ENTITY_KEYS[table]]
    old = max((r for r in state[table] if r[ENTITY_KEYS[table]] == identity), key=lambda r: r['source_version'])
    sequence = max((r.get('source_sequence', 0) for rows in state.values() for r in rows)) + 1
    row = {**old, 'source_version': old['source_version'] + 1, 'effective_from_raw': start, 'source_valid_to_raw': None, 'source_sequence': sequence, 'op_type': kind, 'batch_id': 1, 'gmt_create': '2003-04-01T00:00:00', 'gmt_modified': '2003-04-01T00:00:00'}
    if table == 's_item':
        product = next((r for r in state['s_product'] if r['snapshot_id'] == old['product_ref']))
        product = {**product, 'source_version': row['source_version'], 'source_sequence': sequence + 1}
        product['snapshot_id'] = snapshot_id('s_product', product)
        state['s_product'].append(product)
        row['product_ref'] = product['snapshot_id']
    state[table].append(row)
    return row

@pytest.fixture
def temporal_history(baseline):
    for c in CHANNELS.values():
        for row in baseline[c.head]:
            row[c.date_column] = '2003-03-19'
        for row in baseline[c.returns]:
            row[c.return_prefix + '_return_date'] = '2003-03-25'
    for row in baseline['s_inventory']:
        row['invn_date'] = '2003-03-19'
    baseline['s_item'][0]['source_valid_to_raw'] = '2003-03-19'
    append_test_version(baseline, 's_item')
    assert verify_snapshot(baseline) == []
    return baseline

@pytest.mark.parametrize('retired', [False, True])
@pytest.mark.parametrize('group', list(CHANNELS))
def test_return_inherits_original_item_version_after_scd_change(temporal_history, group, retired):
    (state, c) = (temporal_history, CHANNELS[group])
    if retired:
        append_test_version(state, 's_item', start='2003-03-22', kind='D')
    before = canonical(state)
    assert verify_snapshot(state) == []
    assert temporal_diagnostics(state)['status'] == 'NOT_PROVEN'
    assert canonical(state) == before
    state[c.returns][0]['source_item_version'] = 2
    for temporal in (False, True):
        errors = verify_snapshot(state, temporal=temporal)
        assert any(('原单 source_version 不一致' in e for e in errors))
    assert any(('原单 source_version 不一致' in e for e in temporal_diagnostics(state)['errors']))

@pytest.mark.parametrize('group', list(CHANNELS))
def test_return_original_lookup_uses_channel_order_and_line(baseline, group):
    c = CHANNELS[group]
    returned = baseline[c.returns][0]
    returned[c.return_prefix + '_line_number'] = 3
    returned[c.return_prefix + '_item_id'] = 'ITEM2'
    baseline[c.line][1][c.line_prefix + '_item_id'] = 'ITEM2'
    if group == 'store_orders':
        returned[c.return_id] = '0001'
    assert verify_snapshot(baseline) == []
    baseline[c.line][1][c.line_prefix + '_item_id'] = 'ITEM3'
    assert any(('业务身份不一致' in e for e in verify_snapshot(baseline, temporal=False)))

@pytest.mark.parametrize('table,dimension,column,version', [('s_catalog_returns', 's_call_center', 'cret_call_center_id', 'source_call_center_version'), ('s_web_returns', 's_web_page', 'web_page_id', 'source_web_page_version'), ('s_web_returns', 's_web_site', 'wret_web_site_id', None)])
def test_return_head_page_and_unversioned_site_inheritance(temporal_history, table, dimension, column, version):
    state = temporal_history
    state[dimension][0]['source_valid_to_raw'] = '2003-03-19'
    append_test_version(state, dimension)
    append_test_version(state, dimension, start='2003-03-22', kind='D')
    assert verify_snapshot(state) == []
    returned = state[table][0]
    if version is not None:
        returned[version] = 2
        assert any(('原单 source_version 不一致' in e for e in verify_snapshot(state, temporal=False)))
        returned[version] = 1
    returned[column] = state[dimension][1][ENTITY_KEYS[dimension]]
    assert any(('业务身份不一致' in e for e in verify_snapshot(state, temporal=False)))
    assert any(('业务身份不一致' in e for e in temporal_diagnostics(state)['errors']))

@pytest.mark.parametrize('temporal', [False, True])
def test_duplicate_return_order_aliases_are_rejected(baseline, temporal):
    original = baseline['s_store_returns'][0]
    baseline['s_store_returns'].append({**original, 'sret_purchase_id': '000' + original['sret_purchase_id']})
    assert any(('同一原销售行存在重复退货' in e for e in verify_snapshot(baseline, temporal=temporal)))

def test_native_null_inherited_reference_is_not_missing_legacy_metadata(baseline):
    returned = baseline['s_web_returns'][0]
    returned.update(web_page_id=None, source_web_page_version=None)
    assert any(('业务身份不一致' in e for e in verify_snapshot(baseline, temporal=False)))
    baseline['s_web_order_lineitem'][0].update(wlin_web_page_id=None, source_web_page_version=None)
    assert verify_snapshot(baseline) == []

def test_legacy_inherited_reference_without_version_columns():
    from ivmark.data.verify import _inherited_errors
    original = {'plin_item_id': 'ITEM1'}
    inherited = [('sret_item_id', 's_item', original, 'plin_item_id')]
    assert list(_inherited_errors({'sret_item_id': 'ITEM1'}, inherited)) == []
    assert list(_inherited_errors({'sret_item_id': 'ITEM2'}, inherited))
    original['source_item_version'] = 1
    assert list(_inherited_errors({'sret_item_id': 'ITEM1', 'source_item_version': None}, inherited))

def test_processing_store_is_independent_event_reference(temporal_history):
    state = temporal_history
    append_test_version(state, 's_store', entity=1)
    returned = state['s_store_returns'][0]
    returned.update(sret_store_id='STORE2', source_store_version=2)
    assert state['s_purchase'][0]['purc_store_id'] == 'STORE1'
    assert verify_snapshot(state) == []
    returned['source_store_version'] = 1
    assert verify_snapshot(state, temporal=False) == []
    assert any(('事实时点不一致: sret_store_id' in e for e in verify_snapshot(state)))
    returned['source_store_version'] = 2
    append_test_version(state, 's_store', entity=1, start='2003-03-22', kind='D')
    assert any(('引用失效 SCD: sret_store_id' in e for e in verify_snapshot(state)))

@pytest.mark.parametrize('day,version', [('2003-03-19', 1), ('2003-03-25', 2)])
@pytest.mark.parametrize('batch', [0, 1])
def test_inventory_uses_observation_date_not_audit_time(temporal_history, day, version, batch):
    state = temporal_history
    row = state['s_inventory'][0]
    row.update(invn_date=day, source_item_version=version, batch_id=batch, gmt_modified='2003-04-01T23:59:59')
    assert verify_snapshot(state) == []
    row['source_item_version'] = 3 - version
    assert any(('事实时点不一致: invn_item_id' in e for e in verify_snapshot(state)))

@pytest.mark.parametrize('batch', [0, 1])
def test_promotion_start_before_first_version_is_not_audit_time(baseline, batch):
    baseline['s_item'][0]['effective_from_raw'] = '2003-01-02'
    baseline['s_promotion'][0]['batch_id'] = batch
    assert verify_snapshot(baseline, temporal=False) == []
    assert any(('引用失效 SCD: item_id' in e for e in verify_snapshot(baseline)))

@pytest.mark.parametrize('table,column', [('s_promotion', 'prom_start_date'), ('s_inventory', 'invn_date'), ('s_purchase', 'purc_purchase_date'), ('s_store_returns', 'sret_return_date')])
@pytest.mark.parametrize('value', [None, 'unknown'])
def test_unknown_event_dates_fail_without_audit_fallback(baseline, table, column, value):
    baseline[table][0].update({column: value, 'batch_id': 1})
    errors = temporal_diagnostics(baseline)['errors']
    assert any((table + '/' in e and ('时点缺失' in e or '时间字段非法' in e) for e in errors))
    assert verify_snapshot(baseline)

@pytest.mark.parametrize('end', ['2002-12-31', '2003-01-01T00:00:00'])
def test_temporal_rejects_empty_raw_intervals(baseline, end):
    baseline['s_store'][0]['source_valid_to_raw'] = end
    assert verify_snapshot(baseline, temporal=False) == []
    assert any(('有效区间为空' in e for e in verify_snapshot(baseline)))

def test_temporal_rejects_same_calendar_day_versions_even_with_distinct_timestamps(baseline):
    append_test_version(baseline, 's_store', start='2003-01-01T12:00:00')
    assert verify_snapshot(baseline, temporal=False) == []
    assert any(('同一日存在多个 SCD 版本' in e for e in verify_snapshot(baseline)))

@pytest.mark.parametrize('group', list(CHANNELS))
def test_inherited_version_must_be_active_at_sale_even_when_original_matches(temporal_history, group):
    (state, c) = (temporal_history, CHANNELS[group])
    state[c.line][0]['source_item_version'] = 2
    state[c.returns][0]['source_item_version'] = 2
    assert verify_snapshot(state, temporal=False) == []
    errors = temporal_diagnostics(state)['errors']
    assert any((c.returns + '/' in e and '事实时点不一致' in e for e in errors))

def test_event_references_do_not_use_a_version_before_its_effective_timestamp(baseline):
    append_test_version(baseline, 's_store', start='2003-03-20T02:00:00')
    for row in baseline['s_purchase']:
        row.update(purc_purchase_date='2003-03-20', purc_purchase_time=3600, source_store_version=2)
    assert any(('事实时点不一致: purc_store_id' in e for e in verify_snapshot(baseline)))
    for row in baseline['s_purchase']:
        row['source_store_version'] = 1
    assert verify_snapshot(baseline) == []
    for row in baseline['s_purchase']:
        row.update(purc_purchase_time=3 * 3600, source_store_version=2)
    assert verify_snapshot(baseline) == []

def test_short_raw_end_is_not_extended_to_successor(temporal_history):
    temporal_history['s_item'][0]['source_valid_to_raw'] = '2003-03-18'
    assert verify_snapshot(temporal_history, temporal=False) == []
    errors = temporal_diagnostics(temporal_history)['errors']
    assert any(('s_store_returns/' in e and '原始有效区间' in e for e in errors))

def test_expired_successor_does_not_resurrect_an_older_open_version(temporal_history):
    state = temporal_history
    state['s_item'][0]['source_valid_to_raw'] = None
    state['s_item'][-1]['source_valid_to_raw'] = '2003-03-21'
    state['s_inventory'][0]['invn_date'] = '2003-03-25'
    assert verify_snapshot(state, temporal=False) == []
    assert any(('原始有效区间: invn_item_id' in e for e in verify_snapshot(state)))

def test_tombstone_does_not_allow_later_active_resurrection(temporal_history):
    state = temporal_history
    append_test_version(state, 's_item', start='2003-03-22', kind='D')
    append_test_version(state, 's_item', start='2003-03-23')
    state['s_inventory'][0].update(invn_date='2003-03-25', source_item_version=4)
    assert any(('tombstone 后' in e for e in verify_snapshot(state, temporal=False)))
    assert any(('引用失效 SCD: invn_item_id' in e for e in temporal_diagnostics(state)['errors']))

@pytest.mark.parametrize('table', ['s_item', 's_store', 's_call_center', 's_web_page', 's_web_site'])
def test_ods_preflight_rechecks_unchanged_facts_after_new_scd(baseline, table):
    after = copy.deepcopy(baseline)
    append_test_version(after, table)
    operations = [Operation(t, schema.row_key(t, row), None, row) for (t, rows) in after.items() for row in rows if row not in baseline[t]]
    original = canonical(baseline)
    with pytest.raises(VerificationError, match='本批时点校验失败.*事实时点不一致'):
        preflight(baseline, operations, temporal=False)
    assert canonical(baseline) == original

def test_ods_preflight_allows_retired_item_returns_at_original_sale_anchor(temporal_history):
    after = copy.deepcopy(temporal_history)
    append_test_version(after, 's_item', start='2003-03-22', kind='D')
    operations = [Operation(t, schema.row_key(t, row), None, row) for (t, rows) in after.items() for row in rows if row not in temporal_history[t]]
    result = preflight(temporal_history, operations, temporal=False)
    assert verify_snapshot(result) == []

def test_ods_preflight_keeps_unaffected_historical_risk_in_separate_gate(baseline):
    baseline['s_store'][0]['source_valid_to_raw'] = '2003-01-10'
    after = copy.deepcopy(baseline)
    row = append_test_version(after, 's_web_page', entity=1, start='2003-04-01')
    result = preflight(baseline, [Operation('s_web_page', schema.row_key('s_web_page', row), None, row)], temporal=False)
    assert verify_snapshot(result, temporal=False) == []
    assert temporal_diagnostics(result)['status'] == 'BLOCKED'

@pytest.mark.parametrize('profile', ['C-append', 'mixed'])
def test_workload_summary_append_and_iud(baseline, protocol, profile):
    cfg = config(['customer'], profile=profile, size='0.3', profiles={'mixed': [1, 1, 1]})
    ops = []
    kinds = ['I', 'I', 'I'] if profile == 'C-append' else ['I', 'U', 'D']
    for (i, kind) in enumerate(kinds):
        old = baseline['s_customer'][i + 1]
        new = {**old, 'cust_last_name': 'changed', 'batch_id': 1, 'op_type': kind, 'source_sequence': 100000 + i, 'gmt_modified': '2003-04-01T00:00:00'}
        if kind == 'I':
            new.update(cust_customer_id='NEW' + str(i), gmt_create='2003-04-01T00:00:00')
        (before, after) = (None if kind == 'I' else old, None if kind == 'D' else new)
        ops.append(Operation('s_customer', schema.row_key('s_customer', after or before), before, after))
    plan = DeltaPlan(ops, {'customer': cfg.budget('customer', 10, 1).logical_counts}, 1, cfg.fingerprint(), digest(baseline), counts(cfg), cfg.window(1).to_dict())
    summary = plan.workload_summary(cfg)
    expected = {'I': 3, 'U': 0, 'D': 0} if profile == 'C-append' else {'I': 1, 'U': 1, 'D': 1}
    group = summary['groups']['customer']
    assert group['baseline_count'] == 10
    assert group['requested_delta_ratio'] == '0.3' and group['actual_delta_ratio'] == 0.3
    assert group['budget'] == cfg.budget('customer', 10, 1).to_dict()
    assert group['logical_counts'] == expected and group['logical_total'] == 3
    table = summary['tables']['s_customer']
    assert table['physical_counts'] == expected
    assert table['distinct_touched_primary_keys'] == table['physical_total'] == 3
    assert table['net_row_change'] == expected['I'] - expected['D']
    assert summary['logical_total'] == summary['physical_total'] == 3
    assert summary['physical_amplification'] == 1
    assert set(summary['tables']) == set(baseline)
    for (table, spec) in schema.table_specs().items():
        report = summary['tables'][table]
        if spec['kind'] in ('static', 'snapshot'):
            assert report['physical_counts'] == {'I': 0, 'U': 0, 'D': 0}
            assert report['distinct_touched_primary_keys'] == report['net_row_change'] == 0
        assert report['static'] == (spec.get('group') == 'static')
        assert report['immutable'] == bool(spec.get('immutable', False))

@pytest.mark.parametrize('kind', ['U', 'D'])
def test_workload_summary_scd_update_and_tombstone_are_physical_append(baseline, protocol, kind):
    cfg = config(['web_page'], profile='change', size='0.1', profiles={'change': [0, 1, 0] if kind == 'U' else [0, 0, 1]})
    row = {**baseline['s_web_page'][1], 'source_version': 2, 'wpag_char_cnt': 101, 'op_type': kind, 'batch_id': 1, 'source_sequence': 100000, 'gmt_create': '2003-04-01T00:00:00', 'gmt_modified': '2003-04-01T00:00:00', 'effective_from_raw': '2003-04-01T00:00:00'}
    set_protocol(protocol, cfg, baseline, [Operation('s_web_page', schema.row_key('s_web_page', row), None, row)])
    plan = plan_delta(cfg, baseline, counts(cfg), 1, _jar(cfg))
    summary = plan.workload_summary(cfg)
    assert summary['groups']['web_page']['logical_counts'][kind] == 1
    assert summary['groups']['web_page']['logical_total'] == 1
    report = summary['tables']['s_web_page']
    assert report['physical_counts'] == {'I': 1, 'U': 0, 'D': 0}
    assert report['net_row_change'] == report['distinct_touched_primary_keys'] == 1

@pytest.mark.parametrize('group', list(CHANNELS))
@pytest.mark.parametrize('kind', ['U', 'D'])
def test_workload_summary_order_cascade_is_not_extra_logical_events(baseline, protocol, group, kind):
    returns = group.replace('orders', 'returns')
    cfg = config([group, returns], profile='change', size='0.1', profiles={'change': [0, 1, 0] if kind == 'U' else [0, 0, 1]}, delta_sizes={'custom': '0.1', 'tiny': '0.001'}, group_options={returns: {'delta_size': 'tiny'}})
    channel = CHANNELS[group]
    ops = []
    for (table, field) in ((channel.head, channel.head_id), (channel.line, channel.line_id), (channel.returns, channel.return_id)):
        for row in baseline[table]:
            if str(row[field]) == '1':
                after = {**row, 'batch_id': 1, 'op_type': 'U', 'source_sequence': 100000 + len(ops), 'gmt_modified': '2003-04-01T00:00:00'} if kind == 'U' else None
                ops.append(Operation(table, schema.row_key(table, row), row, after))
    set_protocol(protocol, cfg, baseline, ops)
    frozen = {group: 10, returns: 10}
    protocol['expected']['baseline_counts'] = frozen
    protocol['response']['baseline_counts'] = frozen
    summary = plan_delta(cfg, baseline, frozen, 1, _jar(cfg)).workload_summary(cfg)
    assert summary['groups'][group]['logical_counts'][kind] == 1
    assert summary['groups'][returns]['logical_total'] == 0
    assert summary['logical_total'] == 1 and summary['physical_total'] == 4
    assert summary['physical_amplification'] == 4
    for (table, count) in ((channel.head, 1), (channel.line, 2), (channel.returns, 1)):
        report = summary['tables'][table]
        assert report['physical_counts'][kind] == report['distinct_touched_primary_keys'] == count
        assert report['net_row_change'] == (-count if kind == 'D' else 0)

@pytest.mark.parametrize('n', [0, 10])
def test_workload_summary_zero_baseline_and_rounded_zero_budget(baseline, protocol, n):
    cfg = config(['customer'], size='0.001')
    set_protocol(protocol, cfg, baseline, [])
    protocol['expected']['baseline_counts'] = counts(cfg, n)
    protocol['response']['baseline_counts'] = counts(cfg, n)
    summary = DeltaPlan([], {'customer': cfg.budget('customer', n, 1).logical_counts}, 1, cfg.fingerprint(), digest(baseline), counts(cfg, n), cfg.window(1).to_dict()).workload_summary(cfg)
    group = summary['groups']['customer']
    assert group['baseline_count'] == n and group['requested_delta_ratio'] == '0.001'
    assert group['budget']['total'] == group['logical_total'] == 0
    assert group['actual_delta_ratio'] == (0 if n else None)
    assert summary['logical_total'] == summary['physical_total'] == 0
    assert summary['physical_amplification'] is None
    assert all((t['distinct_touched_primary_keys'] == 0 for t in summary['tables'].values()))
    json.dumps(summary, allow_nan=False)

def test_workload_summary_inventory_preserves_upsert_budget(baseline, protocol):
    cfg = config(['inventory'], size='0.1')
    row = {**baseline['s_inventory'][0], 'invn_date': '2003-04-01', 'batch_id': 1, 'source_sequence': 100000, 'gmt_create': '2003-04-01T00:00:00', 'gmt_modified': '2003-04-01T00:00:00'}
    set_protocol(protocol, cfg, baseline, [Operation('s_inventory', schema.row_key('s_inventory', row), None, row)])
    summary = plan_delta(cfg, baseline, counts(cfg), 1, _jar(cfg)).workload_summary(cfg)
    assert summary['groups']['inventory']['logical_counts'] == {'UPSERT': 1}
    assert summary['tables']['s_inventory']['physical_counts'] == {'I': 1, 'U': 0, 'D': 0}

@pytest.mark.parametrize('projection', [[0, 0, 1], [0, 1, 0]])
def test_shipment_snapshot_checks_batch_counts_even_if_total_matches(baseline, monkeypatch, projection):
    cfg = config(['inventory', 'catalog_orders', 'web_orders'], inventory_policy='shipment-v1')
    table = 's_inventory'
    baseline[table].append({**baseline[table][0], 'batch_id': 2, 'source_sequence': 100000,
                            'invn_date': '2003-04-02', 'gmt_create': '2003-04-02T00:00:00',
                            'gmt_modified': '2003-04-02T00:00:00'})
    meta = {'tables': [{'table': t, 'count': len(rows)} for t, rows in baseline.items()],
            'shipment_inventory_counts': projection}
    monkeypatch.setattr(local, '_checked_artifact', lambda *args: ('fixture.jar', meta, {}))
    monkeypatch.setattr(local, '_inspect', lambda *args: ('fixture.jar', {}, {}))

    def run(path, config, action, batch_id, *, table):
        packet = direct.request(config, action, batch_id, table=table)
        rows = baseline[table]
        return (''.join(direct.encode_row(table, row, action=action) for row in rows),
                canonical(direct.completion(packet, len(rows))))

    monkeypatch.setattr(local, '_run_direct', run)
    if projection[-1] == 1:
        assert local.local_snapshot(cfg, 'fixture.jar', 2) == apply_reference(baseline, [])
    else:
        with pytest.raises(local.HistoryError, match='JAVA_ROW_INVALID') as caught:
            local.local_snapshot(cfg, 'fixture.jar', 2)
        assert 'shipment_inventory_counts' in caught.value.diagnostics['error']


@pytest.mark.parametrize('kind,declared', [('I', 1), ('I', 2), ('U', 1), ('D', 1)])
def test_shipment_workload_and_delta_check_independent_physical_counts(baseline, kind, declared):
    from ivmark.data.model import summarize_workload_counts

    cfg = config(['inventory', 'catalog_orders', 'web_orders'], inventory_policy='shipment-v1', intensity=0)
    table = 's_inventory'
    old = {**baseline[table][0], 'invn_date': '2003-04-01'}
    after = {**old, 'batch_id': 1, 'source_sequence': 100000,
             'gmt_modified': '2003-04-01T00:00:00', 'op_type': kind}
    if kind == 'I':
        after['gmt_create'] = after['gmt_modified']
    else:
        baseline[table].append(old)
    op = Operation(table, schema.row_key(table, old), None if kind == 'I' else old, None if kind == 'D' else after)
    logical = {g: dict.fromkeys('IUD', 0) for g in ('catalog_orders', 'web_orders')}
    logical['inventory'] = {'UPSERT': declared}
    plan = DeltaPlan([op], logical, 1, cfg.fingerprint(), digest(baseline), counts(cfg), cfg.window(1).to_dict())

    def summarize():
        return summarize_workload_counts(cfg, plan.physical_counts, logical, counts(cfg), 1,
                                         statistics_source='test_physical_counts')

    if kind == 'I' and declared == 1:
        _operation_contract(plan, cfg, baseline)
        for summary in (plan.workload_summary(cfg), summarize()):
            assert summary['groups']['inventory']['budget']['logical_counts'] == {'UPSERT': 1}
            assert summary['tables'][table]['physical_counts'] == {'I': 1, 'U': 0, 'D': 0}
    else:
        with pytest.raises(ValueError, match='insert-only|逻辑计数'):
            _operation_contract(plan, cfg, baseline)
        with pytest.raises(ValueError, match='insert-only|逻辑计数|库存仅允许'):
            plan.workload_summary(cfg)
        with pytest.raises(ValueError, match='insert-only|逻辑计数'):
            summarize()


def test_workload_summary_rejects_duplicate_touched_key_and_forged_counts(baseline, protocol):
    cfg = protocol['config']
    plan = plan_delta(cfg, baseline, counts(cfg), 1, _jar(cfg))
    with pytest.raises(ValueError, match='重复 touched'):
        workload_summary(cfg, [plan.operations[0]] * 2, plan.logical_counts, plan.baseline_counts, 1)
    with pytest.raises(ValueError, match='同批同键'):
        DeltaPlan([plan.operations[0]] * 2, plan.logical_counts, 1)
    for (operations, logical) in (([], plan.logical_counts), (plan.operations, {}), (plan.operations, {'customer': {'I': 0, 'U': True, 'D': 0}})):
        with pytest.raises(ValueError, match='逻辑计数'):
            workload_summary(cfg, operations, logical, plan.baseline_counts, 1)
    with pytest.raises(ValueError, match='指纹'):
        plan.workload_summary(config(['customer'], size='0.5'))

@pytest.mark.parametrize('group', ['promotion', 'customer', 'warehouse', 'catalog_page', 'customer_address'])
def test_real_direct_rejects_non_scd_physical_deletion(group):
    cfg = config([group], 'delete', size='1', profiles={'delete': [0, 0, 1]})
    assert JAR.is_file(), 'Build the new local JAR; never skip or fall back'
    meta = local.metadata(cfg, _jar(cfg))
    state = local.local_history(cfg, _jar(cfg))
    frozen = {group: meta['history_business_counts'][group]}
    assert cfg.budget(group, frozen[group], 1).delete > 0
    before = canonical(state)
    with pytest.raises(PlanningError, match='SCHEDULE_CAPACITY: physical dimension delete unsupported: ' + group):
        plan_delta(cfg, state, frozen, 1, _jar(cfg))
    assert canonical(state) == before
