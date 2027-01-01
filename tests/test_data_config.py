# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""纯配置/值对象验收；SF 矩阵仅验证参数与预算，不代表全量生成。"""
from __future__ import annotations
import copy
import json
from dataclasses import FrozenInstanceError
from decimal import Decimal, localcontext
import pytest
from ivmark.data.config import default_delta_sizes, default_profiles
from ivmark.data.config import GROUPS, DataConfig
from ivmark.data.model import DeltaPlan, Operation, canonical, digest, java_business_number, scd_version_count, scd_business_count
from ivmark.errors import ConfigError

def raw(**cdc):
    return {'version': 'benchmark-data-v1', 'scale': 1, 'cdc': cdc}

@pytest.mark.parametrize('profile', default_profiles())
@pytest.mark.parametrize('size', default_delta_sizes())
@pytest.mark.parametrize('scale', [1, 10, 100])
def test_budget_matrix(profile, size, scale):
    data = raw(profile=profile, delta_size=size)
    data['scale'] = scale
    config = DataConfig.from_dict(data)
    budget = config.budget('store_orders', 100000 * scale, 1)
    total = int(Decimal(str(default_delta_sizes()[size])) * 100000 * scale)
    assert budget.total == total
    assert sum(budget.logical_counts.values()) == total
    weights = default_profiles()[profile]
    assert [budget.insert, budget.update, budget.delete] == [total * w // 100 for w in weights]
    assert config.example == 0

@pytest.mark.parametrize('value', [True, False, 0, -1, 1.0, 1.2, '1', None, float('nan'), float('inf'), 100001, 2 ** 31])
def test_scale_never_truncates(value):
    data = raw()
    data['scale'] = value
    with pytest.raises(ConfigError):
        DataConfig.from_dict(data)

@pytest.mark.parametrize('value', [2, 3, 5, 50, 299, 301, 99999])
def test_undefined_scale_is_rejected_because_dimension_cardinality_is_not_monotonic(value):
    data = raw()
    data['scale'] = value
    with pytest.raises(ConfigError, match='预定义规模'):
        DataConfig.from_dict(data)

@pytest.mark.parametrize('value', [1, 10, 100, 300, 1000, 3000, 10000, 30000, 100000])
def test_defined_scales_are_accepted(value):
    data = raw()
    data['scale'] = value
    assert DataConfig.from_dict(data).scale == value

def test_intensity_scales_every_group_budget_and_enters_fingerprint():
    plain = DataConfig.from_dict(raw(delta_size='S5', groups=['store_orders', 'inventory', 'store_returns']))
    assert plain.intensity == '1' and plain.to_dict()['cdc']['intensity'] == '1'
    scaled = DataConfig.from_dict(raw(delta_size='S5', intensity='2.5', groups=['store_orders', 'inventory', 'store_returns']))
    for group in scaled.groups:
        assert scaled.budget(group, 1000, 1).total == 250 and plain.budget(group, 1000, 1).total == 100
        assert scaled.budget(group, 1000, 1).intensity == '2.5'
    assert scaled.fingerprint() != plain.fingerprint()
    assert DataConfig.from_dict(scaled.to_dict()).fingerprint() == scaled.fingerprint()
    scheduled = DataConfig.from_dict(raw(delta_size='S5', intensity='2.5', groups=['store_orders'], schedule={'3': {'intensity': '0.5'}}))
    assert scheduled.budget('store_orders', 1000, 2).total == 250
    assert scheduled.budget('store_orders', 1000, 3).total == 50
    assert scheduled.intensity_for(3) == '0.5' and scheduled.intensity_for(4) == '2.5'

@pytest.mark.parametrize('intensity', [0, '0', 0.0, Decimal('0.00'), '0.000', '-0.0'])
def test_zero_intensity_normalizes_and_zeroes_every_group_budget(intensity):
    config = DataConfig.from_dict(raw(groups=sorted(GROUPS), intensity=intensity))
    assert config.intensity == config.to_dict()['cdc']['intensity'] == '0'
    assert DataConfig.from_dict(config.to_dict()).fingerprint() == config.fingerprint()
    assert config.fingerprint() == DataConfig.from_dict(raw(groups=sorted(GROUPS), intensity=0)).fingerprint()
    for group in config.groups:
        assert config.ratio(group, 1) == 0
        budget = config.budget(group, 2 ** 63 - 1, 1)
        assert (budget.total, budget.insert, budget.update, budget.delete) == (0, 0, 0, 0)
        assert budget.logical_counts == ({'UPSERT': 0} if group == 'inventory' else {'I': 0, 'U': 0, 'D': 0})
        assert budget.to_dict()['intensity'] == '0'

@pytest.mark.parametrize('intensity', [0, '0', 0.0, Decimal('0.00'), '0.000', '-0.0'])
def test_zero_schedule_intensity_only_pauses_its_batch(intensity):
    config = DataConfig.from_dict(raw(groups=sorted(GROUPS), delta_size='S5', intensity='2.5', schedule={'2': {'intensity': intensity}}))
    assert config.to_dict()['cdc']['schedule']['2']['intensity'] == '0'
    assert DataConfig.from_dict(config.to_dict()).fingerprint() == config.fingerprint()
    for (batch, expected) in [(1, 250), (2, 0), (3, 250)]:
        assert config.intensity_for(batch) == ('0' if batch == 2 else '2.5')
        for group in config.groups:
            budget = config.budget(group, 1000, batch)
            assert config.ratio(group, batch) * 1000 == expected
            assert budget.total == expected
            assert sum(budget.logical_counts.values()) == expected
    assert config.window(2).start == config.window(1).end
    assert config.window(3).start == config.window(2).end

def test_schedule_can_enable_one_batch_with_zero_global_intensity():
    config = DataConfig.from_dict(raw(groups=sorted(GROUPS), delta_size='S5', intensity=0, schedule={'2': {'intensity': '2.5'}}))
    for (batch, expected) in [(1, 0), (2, 250), (3, 0)]:
        for group in config.groups:
            assert config.budget(group, 1000, batch).total == expected

@pytest.mark.parametrize('intensity', [-1, '-0.1', 1001, '1000.0001', 'abc', True, False, None, float('nan'), float('inf'), -float('inf'), 'NaN', 'sNaN', 'Infinity', '-Infinity', Decimal('NaN'), [1], {}])
@pytest.mark.parametrize('scheduled', [False, True])
def test_bad_intensity(intensity, scheduled):
    data = raw(intensity=0, schedule={'2': {'intensity': intensity}}) if scheduled else raw(intensity=intensity)
    with pytest.raises(ConfigError):
        DataConfig.from_dict(data)

def test_effective_ratio_above_one_is_rejected_at_freeze_time():
    with pytest.raises(ConfigError, match='有效比例'):
        DataConfig.from_dict(raw(delta_size='S5', intensity='11'))
    with pytest.raises(ConfigError, match='有效比例'):
        DataConfig.from_dict(raw(delta_size='S1', schedule={'2': {'intensity': '1000', 'delta_size': 'S5'}}))
    assert DataConfig.from_dict(raw(delta_size='S1', intensity=1000)).budget('store_orders', 7, 1).total == 7
    assert DataConfig.from_dict(raw(delta_size='S1', intensity=0, schedule={'2': {'intensity': 1000}})).budget('store_orders', 7, 2).total == 7

@pytest.mark.parametrize('weights', [[1.5, 2, 3], [True, 0, 0], [0, 0, 0], [-1, 2, 3], [1, 2], ['1', 0, 0], [float('nan'), 1, 1]])
@pytest.mark.parametrize('intensity', [0, 1])
def test_bad_weights(weights, intensity):
    with pytest.raises(ConfigError):
        DataConfig.from_dict(raw(profiles={'mine': weights}, intensity=intensity))

@pytest.mark.parametrize('size', [float('nan'), float('inf'), -float('inf'), 'NaN', 'Infinity', 0, '0', 0.0, Decimal('0.00'), -1, 1.1, True, None, [], {}])
@pytest.mark.parametrize('intensity', [0, 1])
def test_bad_sizes(size, intensity):
    with pytest.raises(ConfigError):
        DataConfig.from_dict(raw(delta_sizes={'mine': size}, intensity=intensity))

def test_frozen_roundtrip_no_secrets_and_order_independence():
    data = raw(profiles={'mine': [1, 1, 1]}, delta_sizes={'tiny': '0.0000000000000000001'}, schedule={'2': {'profile': 'mine', 'groups': {'web_orders': {'delta_size': 'tiny'}}}})
    config = DataConfig.from_dict(data)
    fingerprint = config.fingerprint()
    assert 'secret' not in json.dumps(config.to_dict())
    assert DataConfig.from_dict(json.loads(json.dumps(config.to_dict()))).fingerprint() == fingerprint
    data['cdc']['profiles']['mine'][0] = 999
    assert config.profiles['mine'] == (1, 1, 1)
    with pytest.raises((FrozenInstanceError, AttributeError)):
        config.scale = 100
    with pytest.raises(TypeError):
        config.schedule['2']['groups']['web_orders']['delta_size'] = 'S1'
    exported = config.to_dict()
    exported['cdc']['profiles']['mine'][0] = 999
    assert config.fingerprint() == fingerprint
    reordered = dict(reversed(list(config.to_dict().items())))
    assert DataConfig.from_dict(reordered).fingerprint() == fingerprint

def test_largest_remainder_ties_zero_and_precise_floor():
    config = DataConfig.from_dict(raw(profiles={'equal': [1, 1, 1]}, profile='equal', delta_sizes={'all': 1}, delta_size='all'))
    assert config.budget('store_orders', 2, 1).logical_counts == {'I': 1, 'U': 1, 'D': 0}
    assert config.budget('store_orders', 1, 1).logical_counts == {'I': 1, 'U': 0, 'D': 0}
    assert config.budget('store_orders', 0, 1).total == 0
    config = DataConfig.from_dict(raw(delta_sizes={'exact': '0.29'}, delta_size='exact'))
    assert config.budget('store_orders', 100, 1).total == 29
    with pytest.raises(ConfigError):
        config.budget('store_orders', 100.5, 1)

def test_decimal_ratio_never_rounds_under_ambient_context():
    ratio = '0.' + '0' + '9' * 80
    data = raw(delta_sizes={'exact': ratio}, delta_size='exact')
    normal = DataConfig.from_dict(data)
    assert normal.delta_sizes['exact'] == ratio
    assert normal.budget('store_orders', 10, 1).total == 0
    with localcontext() as context:
        context.prec = 6
        limited = DataConfig.from_dict(data)
        assert limited.fingerprint() == normal.fingerprint()
        assert limited.budget('store_orders', 10, 1).total == 0
    normalized = DataConfig.from_dict(raw(delta_sizes={'exact': '0.2900'}, delta_size='exact'))
    assert normalized.delta_sizes['exact'] == '0.29'

def test_schedule_precedence_and_special_modes():
    config = DataConfig.from_dict(raw(groups=['store_orders', 'item', 'store_returns', 'inventory'], group_options={'item': {'profile': 'C-scd'}, 'inventory': {'profile': 'upsert'}}, schedule={'2': {'profile': 'C-append', 'delta_size': 'S5', 'groups': {'store_orders': {'profile': 'C-oltp', 'delta_size': 'S4'}}}}))
    assert config.resolve('item', 1) == ('C-scd', 'S3')
    assert config.resolve('item', 2) == ('C-append', 'S5')
    assert config.resolve('store_orders', 2) == ('C-oltp', 'S4')
    assert config.resolve('store_returns', 2) == ('append', 'S5')
    assert config.budget('inventory', 100, 2).logical_counts == {'UPSERT': 10}
    assert config.resolve('item', 3) == ('C-scd', 'S3')

def test_fixed_counts_and_cadence_merge_by_option_on_absolute_batches():
    data = raw(groups=['item', 'store_orders'], intensity=0,
               group_options={'item': {'profile': 'C-scd', 'cadence': [3, 4], 'fixed_counts': [1, 2, 3]},
                              'store_orders': {'cadence': [1, 2]}},
               schedule={'1': {'groups': {'item': {'fixed_counts': [9, 0, 0]}}, 'intensity': 1},
                         '2': {'groups': {'item': {'cadence': [2, 1]}}, 'intensity': 1},
                         '3': {'groups': {'item': {'profile': 'C-append', 'fixed_counts': [0, 1, 0]}}}})
    config = DataConfig.from_dict(data)
    assert config.budget('item', 1, 1).total == 0
    assert config.budget('item', 1, 2).logical_counts == {'I': 1, 'U': 2, 'D': 3}
    budget = config.budget('item', 1, 3)
    assert (budget.total, budget.profile, budget.intensity) == (1, 'C-append', '0')
    assert budget.logical_counts == {'I': 0, 'U': 1, 'D': 0}
    assert config.budget('item', 1, 4).total == 0
    assert config.budget('item', 1, 7).total == 6
    assert config.budget('store_orders', 100, 1).total == 1
    assert config.budget('store_orders', 100, 2).total == 0
    assert DataConfig.from_java_config(config.to_java_config()).fingerprint() == config.fingerprint()
    data['cdc']['group_options']['item']['fixed_counts'][0] = 99
    assert config.to_dict()['cdc']['group_options']['item']['fixed_counts'] == [1, 2, 3]


@pytest.mark.parametrize('name,value', [('cadence', [1]), ('cadence', [0, 1]), ('cadence', [1, 129]),
                                       ('cadence', [True, 1]), ('cadence', [1, 1.0]), ('cadence', None),
                                       ('fixed_counts', [0, 0]), ('fixed_counts', [-1, 0, 0]),
                                       ('fixed_counts', [0, False, 0]), ('fixed_counts', [0, 0, 1.0]),
                                       ('fixed_counts', ['1', 0, 0]), ('fixed_counts', None)])
@pytest.mark.parametrize('scheduled', [False, True])
def test_group_quota_options_are_strict(name, value, scheduled):
    groups = {'item': {name: value}}
    override = {'schedule': {'1': {'groups': groups}}} if scheduled else {'group_options': groups}
    with pytest.raises(ConfigError, match=name):
        DataConfig.from_dict(raw(groups=['item'], **override))


@pytest.mark.parametrize('group', ['store_orders', 'catalog_returns', 'inventory'])
def test_fixed_counts_are_entity_only(group):
    with pytest.raises(ConfigError, match='fixed_counts'):
        DataConfig.from_dict(raw(groups=[group], group_options={group: {'fixed_counts': [0, 0, 0]}}))


@pytest.mark.parametrize('name,value', [('cadence', [1, 1]), ('fixed_counts', [0, 0, 0])])
def test_quota_options_are_not_batch_wide(name, value):
    with pytest.raises(ConfigError, match=name):
        DataConfig.from_dict(raw(groups=['item'], schedule={'1': {name: value}}))


def test_fixed_counts_do_not_disable_ratio_validation():
    with pytest.raises(ConfigError, match='有效比例'):
        DataConfig.from_dict(raw(groups=['item'], delta_size='S5', intensity=11,
                                 group_options={'item': {'cadence': [128, 128], 'fixed_counts': [0, 0, 0]}}))


@pytest.mark.parametrize('override', [{'inventory_policy': None}, {'inventory_policy': False},
                                     {'inventory_policy': 'legacy'}, {'round_granularity': 'hour'},
                                     {'groups': ['catalog_orders', 'inventory']},
                                     {'groups': ['web_orders', 'inventory']},
                                     {'groups': ['catalog_orders', 'web_orders']},
                                     {'group_options': {'inventory': {}}},
                                     {'schedule': {'128': {'groups': {'inventory': {}}}}}])
def test_shipment_inventory_requires_explicit_compatible_scope(override):
    cdc = {'inventory_policy': 'shipment-v1', 'groups': ['inventory', 'catalog_orders', 'web_orders']}
    with pytest.raises(ConfigError, match='inventory_policy|shipment-v1'):
        DataConfig.from_dict(raw(**(cdc | override)))


def test_shipment_budget_uses_derived_count_only_in_inventory_and_freezes_on_wire():
    from ivmark.data import codec

    data = raw(groups=['inventory', 'catalog_orders', 'web_orders'], inventory_policy='shipment-v1',
               schedule={'2': {'intensity': 0}})
    cfg = DataConfig.from_dict(data)
    assert cfg.shipment_inventory is True
    assert cfg.budget('inventory', 100, 1).logical_counts == {'UPSERT': 0}
    assert cfg.budget('inventory', 1, 2, shipment_count=17).logical_counts == {'UPSERT': 17}
    assert cfg.budget('catalog_orders', 100, 2, shipment_count=17).total == 0
    for invalid in (True, -1, '1', 1.0):
        with pytest.raises(ConfigError, match='shipment_count'):
            cfg.budget('inventory', 100, 1, shipment_count=invalid)
    packet = codec.request(cfg, 'metadata', 0)
    assert packet['config']['cdc']['inventory_policy'] == 'shipment-v1'
    assert codec._checked_request(packet) == packet
    assert DataConfig.from_java_config(packet['config']).fingerprint() == cfg.fingerprint()

    del data['cdc']['inventory_policy']
    legacy = DataConfig.from_dict(data)
    assert legacy.shipment_inventory is False and legacy.fingerprint() != cfg.fingerprint()
    assert 'inventory_policy' not in legacy.to_dict()['cdc']
    assert legacy.budget('inventory', 100, 1, shipment_count=17).logical_counts == {'UPSERT': 1}


def test_default_config_and_request_bytes_remain_frozen():
    from ivmark.data import codec

    cfg = DataConfig.from_dict({'version': 'benchmark-data-v1', 'scale': 1})
    assert digest(cfg.to_dict()) == '8519638ef19cd6ff793fe91957a0e517ce2b0c860bd001688978f39903ceca2e'
    assert cfg.fingerprint() == '74c6c29ff54d5bd0911a3a77a0cbbabac0a9511d3a5abf8d43fad466d77ff1f5'
    assert digest(codec.request(cfg, 'metadata', 0)) == '6c634407806d9648f8e3757419ecb1a236d3f1accaf116c9c7a873410fd141c6'


@pytest.mark.parametrize('cdc', [{'schedule': []}, {'schedule': {'01': {}}}, {'schedule': {'0': {}}}, {'schedule': {'1': {'wat': 1}}}, {'groups': ['date_dim']}, {'groups': ['s_category']}, {'groups': ['item', 'item']}, {'groups': []}, {'round_granularity': 'week'}, {'lookback_days': 7.1}, {'group_options': {'inventory': {}}}, {'groups': ['inventory'], 'group_options': {'inventory': {'profile': 'C-append'}}}, {'groups': ['store_returns'], 'schedule': {'1': {'groups': {'store_returns': {'profile': 'C-etl'}}}}}, {'profiles': {'append': [1, 0, 0]}}, {'secret': 'secret'}, {'schedule': {'1': {'profile': []}}}, {'schedule': {'1': {'delta_size': {}}}}])
def test_unsupported_fails_early(cdc):
    with pytest.raises(ConfigError):
        DataConfig.from_dict(raw(**cdc))

def test_windows_and_sampling():
    data = raw(round_granularity='hour')
    data.update(example=12, scale=100)
    config = DataConfig.from_dict(data)
    assert config.example == 12 and config.scale == 100
    assert config.sampling_mode == 'DIRECT_BOUNDED_MODEL_UNIT_ONLY'
    assert config.baseline_window.start.isoformat() == '2003-01-01T00:00:00'
    assert config.window(1).to_dict() == {'start': '2003-04-01T00:00:00', 'end': '2003-04-01T01:00:00', 'lookback_start': '2003-03-25T00:00:00'}
    assert config.window(25).start.isoformat() == '2003-04-02T00:00:00'
    for field in ('example', 'seed'):
        data[field] = 0.5
        with pytest.raises(ConfigError):
            DataConfig.from_dict(data)
        data[field] = 0
    with pytest.raises(ConfigError):
        config.window(10 ** 18)

@pytest.mark.parametrize('jar', ['https://user:pass@host/a.jar', 'https://host/a.jar?token=secret', 'x\n.jar'])
def test_jar_rejects_embedded_secrets(jar):
    data = raw()
    data['jar'] = jar
    with pytest.raises(ConfigError):
        DataConfig.from_dict(data)

def test_operation_and_plan_roundtrip():
    image = {'id': 1, 'money': '1.00', 'null': None, 'empty': ''}
    op = Operation('t', '[1]', None, image)
    original = op.op_id
    image['id'] = 2
    assert op.op_id == original
    assert Operation.from_dict(op.to_dict()) == op
    assert copy.deepcopy(op.after) == op.after
    assert Operation('t', '[1]', op.after, None).kind == 'D'
    with pytest.raises(TypeError):
        op.after['id'] = 3
    plan = DeltaPlan([op], {'item': {'I': 1, 'U': 0, 'D': 0}}, 1)
    assert DeltaPlan.from_dict(json.loads(json.dumps(plan.to_dict()))).plan_id == plan.plan_id
    assert isinstance(plan.operations, list)
    with pytest.raises(TypeError):
        plan.operations.append(op)
    tampered = plan.to_dict()
    tampered['physical_counts']['t']['I'] = 2
    with pytest.raises(ValueError):
        DeltaPlan.from_dict(tampered)
    with pytest.raises(ValueError):
        DeltaPlan([op, op], {}, 1)
    assert canonical({'b': Decimal('1.20'), 'a': '中'}) == '{"a":"中","b":"1.20"}'
    assert len(digest({})) == 64
    assert digest(None) != digest('') != digest(0) != digest('0')
    with pytest.raises(ValueError):
        canonical(float('nan'))

@pytest.mark.parametrize('section,value', [('logical_counts', {'item': {'I': True, 'U': 0, 'D': 0}}), ('physical_counts', {'t': {'I': 1.0, 'U': 0, 'D': 0}}), ('baseline_counts', {'item': False}), ('baseline_counts', {'item': 2 ** 63}), ('batch_id', 2 ** 63), ('batch_id', True), ('operations', {}), ('operations', [None]), ('config_fingerprint', 1), ('window', []), ('generator', None), ('generator', 'generator-v5'), ('unknown', 0)])
def test_delta_wire_types_are_strict(section, value):
    raw_plan = DeltaPlan([Operation('t', '[1]', None, {'id': 1})], {'item': {'I': 1, 'U': 0, 'D': 0}}, 1).to_dict()
    raw_plan[section] = value
    with pytest.raises(ValueError):
        DeltaPlan.from_dict(raw_plan)

def test_delta_nested_contract_is_frozen_after_wire_roundtrip():
    raw_plan = DeltaPlan([], {'item': {'I': 0, 'U': 0, 'D': 0}}, 1, baseline_counts={'item': 10}, window={'start': '2003-04-01T00:00:00'}).to_dict()
    plan = DeltaPlan.from_dict(raw_plan)
    identity = plan.plan_id
    raw_plan['logical_counts']['item']['I'] = 2
    raw_plan['baseline_counts']['item'] = 20
    raw_plan['window']['start'] = 'changed'
    assert plan.plan_id == identity and plan.generator == 'generator-v6'
    with pytest.raises(TypeError):
        plan.logical_counts['item']['I'] = 2
    with pytest.raises(TypeError):
        plan.baseline_counts['item'] = 20

@pytest.mark.parametrize('seed', [-2 ** 63, -1, 0, 42, 2 ** 63 - 1])
def test_java_long_seed_and_max_scale_roundtrip(seed):
    data = raw()
    data.update(scale=100000, seed=seed)
    cfg = DataConfig.from_dict(data)
    assert cfg.seed == seed and cfg.scale == 100000
    assert cfg.sampling_mode == 'DIRECT_FULL_DOMAIN_UNVERIFIED'
    assert DataConfig.from_dict(cfg.to_dict()).fingerprint() == cfg.fingerprint()

@pytest.mark.parametrize('field,value', [('seed', -2 ** 63 - 1), ('seed', 2 ** 63), ('example', -1), ('example', True), ('example', 101), ('example', 2 ** 63)])
def test_java_option_integer_bounds(field, value):
    data = raw()
    data[field] = value
    with pytest.raises(ConfigError):
        DataConfig.from_dict(data)

@pytest.mark.parametrize('limit', [0, 1, 12, 100])
def test_sample_limit_has_closed_semantics_in_frozen_identity(limit):
    data = raw()
    data.update(example=limit, scale=100000)
    cfg = DataConfig.from_dict(data)
    assert cfg.sampling_mode == ('DIRECT_BOUNDED_MODEL_UNIT_ONLY' if limit else 'DIRECT_FULL_DOMAIN_UNVERIFIED')
    assert DataConfig.from_dict(cfg.to_dict()).fingerprint() == cfg.fingerprint()

@pytest.mark.parametrize('total,base,versions,entities', [(1, 1, 1, 1), (2, 2, 1, 2), (3, 2, 2, 2), (4, 4, 1, 3), (5, 4, 2, 3), (6, 4, 3, 3), (50, 50, 1, 26)])
def test_source_scd_tail_never_invents_versions(total, base, versions, entities):
    assert scd_version_count(base, total) == versions
    assert scd_business_count(total) == entities

@pytest.mark.parametrize('base,total', [(0, 6), (3, 6), (5, 6), (7, 6), (True, 6)])
def test_bad_scd_base_is_not_a_business_entity(base, total):
    with pytest.raises(ValueError):
        scd_version_count(base, total)

@pytest.mark.parametrize('key', ['0', 'A' * 16, 'P' * 16, 'Z' * 16, None])
def test_invalid_java_identity_is_not_interpreted_as_zero(key):
    with pytest.raises(ValueError):
        java_business_number(key)


@pytest.mark.parametrize('field', ['jar', 'generate', 'datagen', 'type', 'engine', 'endpoint', 'token', 'budget', 'session', 'query'])
def test_public_data_config_rejects_every_old_or_platform_field(field):
    data = {'version': 'benchmark-data-v1', 'scale': 1, field: 'not-public'}
    with pytest.raises(ConfigError):
        DataConfig.from_dict(data)


@pytest.mark.parametrize('version', [None, 'generator-v6', 'ods-config-v2', 1, True])
def test_public_version_is_mandatory_and_exact(version):
    with pytest.raises(ConfigError):
        DataConfig.from_dict({'version': version, 'scale': 1})


def test_data_config_and_java_machine_contract_are_separate():
    cfg = DataConfig.from_dict({'version': 'benchmark-data-v1', 'scale': 1})
    assert cfg.seed == 42 and cfg.example == 0
    assert not hasattr(cfg, 'sample_limit') and not hasattr(cfg, 'jar')
    assert cfg.groups == ('catalog_orders', 'store_orders', 'web_orders')
    assert (cfg.profile, cfg.delta_size, cfg.intensity, cfg.round_granularity, cfg.lookback_days) == ('C-etl', 'S3', '1', 'day', 7)
    packet_config = cfg.to_java_config()
    assert packet_config['generate'] == {'data_model': 'ods_v1', 'scale': 1, 'seed': 42, 'jar': '', 'sample_limit': 0}
    assert DataConfig.from_java_config(packet_config).to_dict() == cfg.to_dict()
    with pytest.raises(ConfigError):
        DataConfig.from_dict(packet_config)
    packet_config['generate']['jar'] = 'host.jar'
    with pytest.raises(ConfigError):
        DataConfig.from_java_config(packet_config)
