"""Streaming official DIGen inputs for the standard openivm 50-model workload.

SPEC[name]['columns'] is an ordered list of (name, ODPS type). source_files()
returns the files for *one* batch; rows() yields append tuples, not a cumulative
snapshot. Each spec also exposes files(directory, batch) and iter_rows(...).
Pass the directory containing Batch1/Batch2/Batch3 (independently for SF10/100).
No generation, remote access, PKs, synthetic mutations, counts or audits.

Schemas follow TpcdiToDelta.scala and staging initialization follows
BatchLoader.scala. XML is flattened, with numeric phone codes/extensions and
string local numbers matching the bronze model. CSV/text defaults to UTF-8;
an explicit encoding keyword supports a known alternative source encoding.
XML is opened as bytes so its own encoding declaration is respected.
"""

import csv
import struct
from datetime import date, datetime
from pathlib import Path
import re
import xml.etree.ElementTree as ET


class InputFormatError(ValueError):
    """A source record cannot be represented by its declared schema."""


def _columns(definition):
    return [tuple(field.split(':')) for field in definition.split()]


CDC = _columns('cdc_flag:STRING cdc_dsn:BIGINT')
DATE = _columns('''
    sk_dateid:BIGINT datevalue:DATE datedesc:STRING
    calendaryearid:INT calendaryeardesc:STRING calendarqtrid:INT calendarqtrdesc:STRING
    calendarmonthid:INT calendarmonthdesc:STRING calendarweekid:INT calendarweekdesc:STRING
    dayofweeknum:INT dayofweekdesc:STRING fiscalyearid:INT fiscalyeardesc:STRING
    fiscalqtrid:INT fiscalqtrdesc:STRING holidayflag:BOOLEAN
''')
TIME = _columns('''
    sk_timeid:BIGINT timevalue:STRING hourid:INT hourdesc:STRING minuteid:INT
    minutedesc:STRING secondid:INT seconddesc:STRING
    markethoursflag:BOOLEAN officehoursflag:BOOLEAN
''')
HR = _columns('''
    employeeid:STRING managerid:STRING employeefirstname:STRING employeelastname:STRING
    employeemi:STRING employeejobcode:STRING employeebranch:STRING
    employeeoffice:STRING employeephone:STRING
''')
TRADE = _columns('''
    t_id:BIGINT t_dts:TIMESTAMP t_st_id:STRING t_tt_id:STRING t_is_cash:TINYINT
    t_s_symb:STRING t_qty:INT t_bid_price:DOUBLE t_ca_id:BIGINT t_exec_name:STRING
    t_trade_price:DOUBLE t_chrg:DOUBLE t_comm:DOUBLE t_tax:DOUBLE
''')
TRADE_HISTORY = _columns('th_t_id:BIGINT th_dts:TIMESTAMP th_st_id:STRING')
DAILY_MARKET = _columns('''
    dm_date:DATE dm_s_symb:STRING dm_close:DOUBLE dm_high:DOUBLE dm_low:DOUBLE dm_vol:INT
''')
WATCH_HISTORY = _columns('w_c_id:BIGINT w_s_symb:STRING w_dts:TIMESTAMP w_action:STRING')
HOLDING_HISTORY = _columns('hh_h_t_id:INT hh_t_id:INT hh_before_qty:INT hh_after_qty:INT')
CASH_TRANSACTION = _columns('ct_ca_id:BIGINT ct_dts:TIMESTAMP ct_amt:DOUBLE ct_name:STRING')
CUSTOMER = CDC + _columns('''
    customerid:BIGINT taxid:STRING status:STRING lastname:STRING firstname:STRING
    middleinitial:STRING gender:STRING tier:TINYINT dob:DATE addressline1:STRING
    addressline2:STRING postalcode:STRING city:STRING stateprov:STRING country:STRING
    c_ctry_1:STRING c_area_1:STRING c_local_1:STRING c_ext_1:STRING
    c_ctry_2:STRING c_area_2:STRING c_local_2:STRING c_ext_2:STRING
    c_ctry_3:STRING c_area_3:STRING c_local_3:STRING c_ext_3:STRING
    email1:STRING email2:STRING lcl_tx_id:STRING nat_tx_id:STRING
''')
ACCOUNT = CDC + _columns('''
    accountid:BIGINT ca_b_id:BIGINT ca_c_id:BIGINT accountdesc:STRING
    taxstatus:TINYINT ca_st_id:STRING
''')
PROSPECT = _columns('''
    agencyid:STRING lastname:STRING firstname:STRING middleinitial:STRING gender:STRING
    addressline1:STRING addressline2:STRING postalcode:STRING city:STRING state:STRING
    country:STRING phone:STRING income:STRING numbercars:INT numberchildren:INT
    maritalstatus:STRING age:INT creditrating:INT ownorrentflag:STRING employer:STRING
    numbercreditcards:INT networth:INT
''')
CUSTOMER_MGMT = _columns('''
    _actionts:TIMESTAMP _actiontype:STRING
    customer__c_id:BIGINT customer__c_tax_id:STRING customer__c_gndr:STRING
    customer__c_tier:INT customer__c_dob:DATE
    customer_name_c_l_name:STRING customer_name_c_f_name:STRING customer_name_c_m_name:STRING
    customer_address_c_adline1:STRING customer_address_c_adline2:STRING
    customer_address_c_zipcode:STRING customer_address_c_city:STRING
    customer_address_c_state_prov:STRING customer_address_c_ctry:STRING
    customer_contactinfo_c_prim_email:STRING customer_contactinfo_c_alt_email:STRING
''')
for _phone in (1, 2, 3):
    CUSTOMER_MGMT += [
        (f'customer_contactinfo_c_phone_{_phone}_{field}', kind)
        for field, kind in (
            ('c_ctry_code', 'BIGINT'), ('c_area_code', 'BIGINT'),
            ('c_local', 'STRING'), ('c_ext', 'BIGINT'),
        )
    ]
CUSTOMER_MGMT += _columns('''
    customer_taxinfo_c_lcl_tx_id:STRING customer_taxinfo_c_nat_tx_id:STRING
    customer_account__ca_id:BIGINT customer_account__ca_tax_st:BIGINT
    customer_account_ca_b_id:BIGINT customer_account_ca_name:STRING
    customer__value:STRING customer_account__value:STRING
''')


def _spec(filename, columns, mode='static', delimiter='|', fmt='csv', cdc=False):
    return dict(filename=filename, columns=list(columns), mode=mode,
                delimiter=delimiter, format=fmt, cdc=cdc)


SPEC = {
    'batch1_date': _spec('Date.txt', DATE),
    # Time is in the official input schema, though the 50 models do not reference it.
    'batch1_time': _spec('Time.txt', TIME),
    'batch1_industry': _spec('Industry.txt', _columns('in_id:STRING in_name:STRING in_sc_id:STRING')),
    'batch1_status_type': _spec('StatusType.txt', _columns('st_id:STRING st_name:STRING')),
    'batch1_tax_rate': _spec('TaxRate.txt', _columns('tx_id:STRING tx_name:STRING tx_rate:FLOAT')),
    'batch1_trade_type': _spec('TradeType.txt', _columns('tt_id:STRING tt_name:STRING tt_is_sell:INT tt_is_mrkt:INT')),
    'batch1_hr': _spec('HR.csv', HR, delimiter=','),
    'batch1_trade_history': _spec('TradeHistory.txt', TRADE_HISTORY),
    'batch1_finwire': _spec(None, _columns('line:STRING rec_type:STRING pts:TIMESTAMP'), fmt='finwire'),
    'batch1_customer_mgmt': _spec('CustomerMgmt.xml', CUSTOMER_MGMT, fmt='xml'),
    'staging_cash_transaction': _spec('CashTransaction.txt', CDC + CASH_TRANSACTION, mode='a', cdc=True),
    'staging_daily_market': _spec('DailyMarket.txt', CDC + DAILY_MARKET, mode='a', cdc=True),
    'staging_holding_history': _spec('HoldingHistory.txt', CDC + HOLDING_HISTORY, mode='a', cdc=True),
    'staging_prospect': _spec('Prospect.csv', PROSPECT, mode='a', delimiter=','),
    'staging_trade': _spec('Trade.txt', CDC + TRADE, mode='a', cdc=True),
    'staging_watch_history': _spec('WatchHistory.txt', CDC + WATCH_HISTORY, mode='a', cdc=True),
    'staging_account': _spec('Account.txt', ACCOUNT, mode='b'),
    'staging_customer': _spec('Customer.txt', CUSTOMER, mode='b'),
    'staging_batch_date': _spec('BatchDate.txt', _columns('batchdate:DATE'), mode='b'),
}


def source_files(name, directory, batch):
    """Return ordered Paths for this batch; inactive sources return an empty list.

    Only FINWIREyyyyQn files are selected, never *_audit files. Missing active
    files raise FileNotFoundError instead of silently producing partial imports.
    """
    spec = SPEC[name]
    if batch not in (1, 2, 3):
        raise ValueError('batch must be 1, 2 or 3')
    if (spec['mode'] == 'static' and batch != 1) or (spec['mode'] == 'b' and batch == 1):
        return []
    folder = Path(directory) / f'Batch{batch}'
    if spec['format'] == 'finwire':
        files = sorted(path for path in folder.iterdir()
                       if re.fullmatch(r'FINWIRE\d{4}Q[1-4]', path.name) and path.is_file())
        if not files:
            raise FileNotFoundError(f'no FINWIREyyyyQn files in {folder}')
        return files
    path = folder / spec['filename']
    if not path.is_file():
        raise FileNotFoundError(path)
    return [path]


_INTEGER_BITS = {'TINYINT': 8, 'INT': 32, 'BIGINT': 64}


def _value(value, kind):
    if value is None or value == '':
        return None
    if kind == 'STRING':
        return value
    if kind in _INTEGER_BITS:
        number = int(value)
        bits = _INTEGER_BITS[kind]
        if not -(1 << (bits - 1)) <= number < (1 << (bits - 1)):
            raise ValueError(f'outside {kind} range')
        return number
    if kind == 'DOUBLE':
        return float(value)
    if kind == 'FLOAT':
        # Scala FloatType is binary32, not a DOUBLE masquerading as FLOAT.
        return struct.unpack('!f', struct.pack('!f', float(value)))[0]
    if kind == 'BOOLEAN':
        if value.lower() not in ('true', 'false'):
            raise ValueError('expected true or false')
        return value.lower() == 'true'
    if kind == 'DATE':
        return date.fromisoformat(value)
    if kind == 'TIMESTAMP':
        # DIGen timestamps are local, without an offset; preserve microseconds.
        result = datetime.fromisoformat(value)
        if result.tzinfo is not None:
            raise ValueError('expected a timezone-free DIGen timestamp')
        return result
    raise ValueError(f'unsupported type {kind}')


def _convert(values, columns, location):
    output = []
    for value, (name, kind) in zip(values, columns):
        try:
            output.append(_value(value, kind))
        except (ValueError, OverflowError, struct.error) as exc:
            raise InputFormatError(f'{location}: {name} ({kind}): {value!r}: {exc}') from exc
    return tuple(output)


def _csv_rows(path, spec, batch, encoding):
    prepend = spec['cdc'] and batch == 1
    columns = spec['columns'][2:] if prepend else spec['columns']
    with path.open('r', encoding=encoding, newline='') as handle:
        reader = csv.reader(handle, delimiter=spec['delimiter'], strict=True)
        try:
            for record in reader:
                location = f'{path}:{reader.line_num}'
                if len(record) != len(columns):
                    raise InputFormatError(
                        f'{location}: expected {len(columns)} fields, got {len(record)}')
                result = _convert(record, columns, location)
                yield (None, None) + result if prepend else result
        except csv.Error as exc:
            raise InputFormatError(f'{path}:{reader.line_num}: {exc}') from exc
        except UnicodeError as exc:
            raise InputFormatError(f'{path}: invalid {encoding} text: {exc}') from exc


_FINWIRE_WIDTH = {'CMP': (543,), 'SEC': (170, 220), 'FIN': (196, 246)}


def _finwire_rows(path, encoding):
    with path.open('r', encoding=encoding, newline='') as handle:
        try:
            for number, raw in enumerate(handle, 1):
                line = raw.rstrip('\r\n')  # Keep all fixed-width spaces.
                rec_type = line[15:18]
                expected = _FINWIRE_WIDTH.get(rec_type)
                if expected is None or len(line) not in expected:
                    raise InputFormatError(
                        f'{path}:{number}: invalid FINWIRE {rec_type!r} width {len(line)}; '
                        f'expected {expected}')
                try:
                    pts = datetime.strptime(line[:15], '%Y%m%d-%H%M%S')
                except ValueError as exc:
                    raise InputFormatError(f'{path}:{number}: invalid FINWIRE timestamp') from exc
                yield line, rec_type, pts
        except UnicodeError as exc:
            raise InputFormatError(f'{path}: invalid {encoding} text: {exc}') from exc


def _local_name(tag):
    return tag.rsplit('}', 1)[-1].rsplit(':', 1)[-1].lower()


_XML_CONTAINERS = {
    'customer', 'customer_name', 'customer_address', 'customer_contactinfo',
    'customer_taxinfo', 'customer_account',
    'customer_contactinfo_c_phone_1', 'customer_contactinfo_c_phone_2',
    'customer_contactinfo_c_phone_3',
}


def _flatten_xml(element):
    fields = {}

    def put(name, value):
        if name in fields:
            raise InputFormatError(f'repeated XML field {name}')
        fields[name] = value

    def visit(node, prefix):
        for key, value in node.attrib.items():
            put(prefix + ('__' if prefix else '_') + _local_name(key), value)
        children = list(node)
        if not children:
            # An attribute-only Customer/Account has no textual _VALUE.
            if node.attrib:
                if node.text and node.text.strip():
                    put(prefix + '__value', node.text)
            elif prefix in _XML_CONTAINERS and (not node.text or not node.text.strip()):
                pass  # An empty optional struct contributes nullable leaves, not a column.
            else:
                put(prefix, node.text)
        else:
            if node.text and node.text.strip():
                put(prefix + '__value', node.text)
            for child in children:
                visit(child, (prefix + '_' if prefix else '') + _local_name(child.tag))

    # Omit the Action container from paths; its attributes keep a leading '_'.
    visit(element, '')
    return fields


def _xml_rows(path, columns):
    known = {name for name, _ in columns}
    with path.open('rb') as handle:
        stack = []
        action_number = 0
        try:
            for event, element in ET.iterparse(handle, events=('start', 'end')):
                if event == 'start':
                    stack.append(element)
                    continue
                if _local_name(element.tag) == 'action':
                    action_number += 1
                    location = f'{path}:Action[{action_number}]'
                    try:
                        fields = _flatten_xml(element)
                        unknown = fields.keys() - known
                        if unknown:
                            raise InputFormatError(f'unknown XML fields {sorted(unknown)}')
                        record = _convert([fields.get(name) for name, _ in columns], columns, location)
                    except InputFormatError as exc:
                        raise InputFormatError(f'{location}: {exc}') from exc
                    # Remove completed Actions, not just their text: bounded memory.
                    if len(stack) > 1:
                        stack[-2].remove(element)
                    element.clear()
                    yield record
                stack.pop()
        except (ET.ParseError, UnicodeError) as exc:
            raise InputFormatError(f'{path}: malformed XML: {exc}') from exc


def rows(name, directory, batch, *, encoding='utf-8-sig'):
    """Yield typed tuples for one append batch, in SPEC column order.

    DATE/TIMESTAMP values are datetime.date/datetime.datetime, numeric values
    are Python int/float, and all absent/empty fields are None. CDC dsn remains
    the original BIGINT sequence. Closing the iterator closes the source file.
    """
    spec = SPEC[name]
    for path in source_files(name, directory, batch):
        if spec['format'] == 'xml':
            yield from _xml_rows(path, spec['columns'])
        elif spec['format'] == 'finwire':
            yield from _finwire_rows(path, encoding)
        else:
            yield from _csv_rows(path, spec, batch, encoding)


def _bind(name):
    def files(directory, batch):
        return source_files(name, directory, batch)

    def iter_rows(directory, batch, *, encoding='utf-8-sig'):
        return rows(name, directory, batch, encoding=encoding)

    SPEC[name]['files'] = files
    SPEC[name]['iter_rows'] = iter_rows


for _name in SPEC:
    _bind(_name)
