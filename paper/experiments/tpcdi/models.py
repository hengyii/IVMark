# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

from graphlib import TopologicalSorter
from pathlib import Path

import jinja2
import sqlglot
from sqlglot import exp
from sqlglot.dialects.spark import Spark
from sqlglot.dialects.hive import Hive


SOURCE_REVISION = "68a71f750909780e1dc791bfe51764782916d628"
MODEL_ROOT = Path(__file__).resolve().parent / "models"
_DIALECTS = {"odps": "hive", "systemx": "systemx", "systemy": "systemy", "flink": "systemy"}
_JINJA = jinja2.Environment(undefined=jinja2.StrictUndefined, keep_trailing_newline=True)
_NULL_KEY = "_dbt_utils_surrogate_key_null_"


def flattencol(name):
    return name.replace(".", "_").lower()


def _surrogate_key(fields):
    if not fields:
        raise ValueError("A surrogate key needs at least one field")
    parts = [f"COALESCE(CAST({field} AS STRING), '{_NULL_KEY}')" for field in fields]
    value = parts[0] if len(parts) == 1 else "CONCAT(" + ", '-', ".join(parts) + ")"
    return "MD5(" + value + ")"


def _render(raw_sql, relations, sources):
    refs, source_names = [], []

    def ref(name):
        if name not in refs:
            refs.append(name)
        return name if relations is None else str(relations[name])

    def source(namespace, name):
        if namespace != "tpcdi":
            raise ValueError(f"Unsupported source namespace: {namespace}")
        if name not in source_names:
            source_names.append(name)
        if sources is None:
            return name
        if (namespace, name) in sources:
            return str(sources[namespace, name])
        return str(sources[name])

    def env_var(name, default=None):
        if name != "TPCDI_BATCH_2_DAYS":
            raise ValueError(f"Unsupported environment variable: {name}")
        return "0"

    sql = _JINJA.from_string(raw_sql).render(
        ref=ref,
        source=source,
        env_var=env_var,
        dbt_utils={"generate_surrogate_key": _surrogate_key},
    )
    return sql, refs, source_names


def _parse(sql):
    dialect = Spark()
    parser = dialect.parser(error_level=sqlglot.ErrorLevel.RAISE)
    # Preserve explicit CAST rather than Spark parser's non-ANSI TRY_CAST rewrite.
    parser.STRICT_CAST = True
    statements = parser.parse(dialect.tokenize(sql), sql)
    if len(statements) != 1 or not isinstance(statements[0], exp.Query):
        raise ValueError("Each model must contain exactly one query")
    return statements[0]


def load_models():
    paths = sorted(MODEL_ROOT.rglob("*.sql"))
    if len(paths) != 50:
        raise ValueError(f"Expected 50 frozen models, found {len(paths)}")
    models = {}
    for path in paths:
        name = path.stem
        if name in models:
            raise ValueError(f"Duplicate model name: {name}")
        raw_sql = path.read_text(encoding="utf-8")
        sql, refs, sources = _render(raw_sql, None, None)
        _parse(sql)
        relative = path.relative_to(MODEL_ROOT)
        layer = "analytics" if relative.parts[:2] == ("gold", "analytics") else relative.parts[0]
        if layer not in {"bronze", "silver", "gold", "analytics", "work"}:
            raise ValueError(f"Unknown model layer: {layer}")
        models[name] = dict(
            name=name, path=str(path), refs=refs, sources=sources, layer=layer, raw_sql=raw_sql
        )
    for model in models.values():
        missing = set(model["refs"]) - models.keys()
        if missing:
            raise ValueError(f"Unknown refs in {model['name']}: {sorted(missing)}")
    order = TopologicalSorter({name: model["refs"] for name, model in models.items()}).static_order()
    return [models[name] for name in order]


def _expand_windows(tree):
    for select in tree.find_all(exp.Select):
        definitions = {window.name.lower(): window for window in select.args.get("windows", [])}
        if not definitions:
            continue
        for window in select.find_all(exp.Window):
            alias = window.args.get("alias")
            if alias is None or window.find_ancestor(exp.Select) is not select:
                continue
            definition = definitions.get(alias.name.lower())
            if definition is None:
                raise ValueError(f"Unknown named window: {alias.name}")
            if definition.args.get("alias"):
                raise ValueError("Inherited named windows are not present in openivm50")
            for key in ("partition_by", "order", "spec"):
                value = definition.args.get(key)
                if value and not window.args.get(key):
                    window.set(key, [item.copy() for item in value] if isinstance(value, list) else value.copy())
            window.set("alias", None)
        select.set("windows", None)


def _flatten_customer_mgmt(tree):
    for cte in tree.find_all(exp.CTE):
        if cte.alias.lower() != "batch1_xml":
            continue
        for column in list(cte.this.find_all(exp.Column)):
            parts = [part.name for part in column.parts]
            if parts[0].lower() == "customer" or (
                len(parts) == 1 and parts[0].lower() in {"_actionts", "_actiontype"}
            ):
                column.replace(exp.column(flattencol(".".join(parts))))


def _systemx_customer_forward_fill(tree):
    with_clause = tree.args['with'] if 'with' in tree.args else tree.args['with_']
    customer = with_clause.expressions[-1].this
    windows = [window for window in customer.find_all(exp.Window)
               if isinstance(window.this, exp.IgnoreNulls) and isinstance(window.this.this, exp.LastValue)]
    partition = windows[0].args['partition_by']
    order = windows[0].args['order']
    peers = [*partition, *(item.this for item in order.expressions)]
    ordinal = exp.column('_fill_ordinal')
    ranked = exp.select('*', exp.alias_(exp.Window(this=exp.RowNumber(),
                        partition_by=[col.copy() for col in partition], order=order.copy()), ordinal.name)).from_('s1')
    fills = []
    # ROWS is supported by SystemX; take the value at the end of each peer group to retain Spark RANGE semantics.
    for window in windows:
        fill = window.copy()
        fill.set('order', exp.Order(expressions=[exp.Ordered(this=ordinal.copy())]))
        fill.set('spec', exp.WindowSpec(kind='ROWS', start='UNBOUNDED', start_side='PRECEDING', end='CURRENT ROW'))
        alias = '_fill_' + window.this.this.this.name
        fills.append(exp.alias_(fill, alias))
        window.replace(exp.Window(this=exp.FirstValue(this=exp.column(alias)),
                                  partition_by=[col.copy() for col in peers],
                                  order=exp.Order(expressions=[exp.Ordered(this=ordinal.copy(), desc=True)])))
    filled = exp.select('*', *fills).from_('customer_ranked')
    customer.args['from_' if 'from_' in customer.args else 'from'].this.replace(exp.to_table('customer_filled'))
    with_clause.set('expressions', [*with_clause.expressions[:-1],
                                  exp.CTE(this=ranked, alias=exp.TableAlias(this=exp.to_identifier('customer_ranked'))),
                                  exp.CTE(this=filled, alias=exp.TableAlias(this=exp.to_identifier('customer_filled'))),
                                  with_clause.expressions[-1]])


def _systemx_company_lookup(tree):
    ctes = list(tree.ctes)
    select = ctes[0].this if ctes else tree
    left = select.find(exp.From).this.copy()
    lookups = []
    # Inner joins apply the interval predicate; equality-only outer joins preserve unmatched rows and match multiplicity.
    for join in select.args['joins']:
        company = join.this.alias_or_name
        equality = join.args['on'].this
        left_key, right_key = equality.this, equality.expression
        lookup = f'_company_lookup_{company}'
        keys = exp.select(exp.alias_(left_key.copy(), '_lookup_key'),
                          exp.alias_(exp.column('pts', table='s'), '_lookup_pts')).distinct().from_(left.copy())
        predicate = exp.and_(exp.EQ(this=exp.column('_lookup_key', table='k'), expression=right_key.copy()),
                             exp.Between(this=exp.column('_lookup_pts', table='k'),
                                         low=exp.column('effective_timestamp', table=company),
                                         high=exp.column('end_timestamp', table=company)))
        lookup_query = exp.select('k._lookup_key', 'k._lookup_pts', f'{company}.name', f'{company}.company_id').from_(
            keys.subquery('k')).join(join.this.copy(), on=predicate)
        lookups.append(exp.CTE(this=lookup_query, alias=exp.TableAlias(this=exp.to_identifier(lookup))))
        join.set('this', exp.alias_(exp.to_table(lookup), company, table=True))
        join.set('on', exp.and_(exp.EQ(this=left_key.copy(), expression=exp.column('_lookup_key', table=company)),
                                 exp.EQ(this=exp.column('pts', table='s'),
                                        expression=exp.column('_lookup_pts', table=company))))
    tree.set('with_', exp.With(expressions=[*lookups, *ctes]))


def _flink_compact_date(value):
    def substring(start, length):
        return exp.Substring(this=value.copy(), start=exp.Literal.number(start), length=exp.Literal.number(length))

    iso = exp.Anonymous(this='CONCAT', expressions=[substring(1, 4), exp.Literal.string('-'),
                        substring(5, 2), exp.Literal.string('-'), substring(7, 2)])
    parsed = exp.TryCast(this=iso, to=exp.DataType.build('DATE'))
    # The round trip rejects lenient date parsing and strings with trailing data.
    canonical = exp.Anonymous(this='DATE_FORMAT', expressions=[exp.cast(parsed.copy(), 'TIMESTAMP(3)'),
                              exp.Literal.string('yyyyMMdd')])
    return exp.Case(ifs=[exp.If(this=exp.EQ(this=canonical, expression=value.copy()), true=parsed)])


def _flink_customer_forward_fill(tree):
    with_clause = tree.args['with_']
    customer = with_clause.expressions[-1].this
    windows = [window for window in customer.find_all(exp.Window)
               if isinstance(window.this, exp.IgnoreNulls) and isinstance(window.this.this, exp.LastValue)]
    partition = windows[0].args['partition_by']
    order = windows[0].args['order']
    peers = [*partition, *(item.this for item in order.expressions)]
    ordinal = exp.column('_fill_ordinal')

    def preceding(function, group, descending=False):
        return exp.Window(this=function, partition_by=[key.copy() for key in group],
                          order=exp.Order(expressions=[exp.Ordered(this=ordinal.copy(), desc=descending)]),
                          spec=exp.WindowSpec(kind='ROWS', start='UNBOUNDED', start_side='PRECEDING',
                                              end='CURRENT ROW'))

    rank = exp.Window(this=exp.RowNumber(), partition_by=[key.copy() for key in partition], order=order.copy())
    # A direct ROW_NUMBER projection can collide with the next window's internal w0$o0 name.
    ranked = exp.select('*', exp.alias_(exp.cast(rank, 'DECIMAL(20, 0)'), ordinal.name)).from_('s1')
    keys, filled = [], []
    # Rows at the same Spark RANGE boundary share the value at the end of their peer group.
    for window in windows:
        value = window.this.this.this
        key = '_fill_key_' + value.name
        alias = '_fill_' + value.name
        nonnull_ordinal = exp.Case(ifs=[exp.If(this=exp.Not(this=exp.Is(this=value.copy(), expression=exp.Null())),
                                               true=ordinal.copy())])
        keys.append(exp.alias_(preceding(exp.Max(this=nonnull_ordinal), partition), key))
        # Flink's FIRST_VALUE does not accept DATE; a date's ISO string is lossless.
        first_input = exp.cast(value.copy(), 'STRING') if value.name == 'dob' else value.copy()
        filled.append(exp.alias_(preceding(exp.FirstValue(this=first_input), [*partition, exp.column(key)]), alias))
        peer_value = preceding(exp.FirstValue(this=exp.column(alias)), peers, descending=True)
        window.replace(exp.cast(peer_value, 'DATE') if value.name == 'dob' else peer_value)
    ctes = {'customer_ranked': ranked,
            'customer_fill_keys': exp.select('*', *keys).from_('customer_ranked'),
            'customer_filled': exp.select('*', *filled).from_('customer_fill_keys')}
    customer.args['from_'].this.replace(exp.to_table('customer_filled'))
    with_clause.set('expressions', [*with_clause.expressions[:-1],
                                  *(exp.CTE(this=query, alias=exp.TableAlias(this=exp.to_identifier(name)))
                                    for name, query in ctes.items()),
                                  with_clause.expressions[-1]])


def _rewrite_flink(tree, model_name):
    if model_name == 'crm_customer_mgmt':
        for cast in list(tree.find_all(exp.Cast)):
            if (isinstance(cast.this, exp.Column) and cast.this.name.lower() == 'cdc_dsn'
                    and cast.to.is_type('TIMESTAMP')):
                epoch = exp.Anonymous(this='TO_TIMESTAMP_LTZ', expressions=[cast.this.copy(), exp.Literal.number(0)])
                cast.replace(exp.cast(epoch, 'TIMESTAMP(6)'))
    elif model_name == 'dim_customer':
        _flink_customer_forward_fill(tree)
    elif model_name == 'dim_account':
        broker_join = next(join for join in tree.find_all(exp.Join) if join.args.get('using'))
        broker_id = exp.TryCast(this=exp.column('broker_id', table='b'), to=exp.DataType.build('BIGINT'))
        broker_join.set('using', None)
        broker_join.set('on', exp.EQ(this=exp.column('broker_id', table='a'), expression=broker_id))
    elif model_name == 'fact_market_history':
        for interval_join in tree.find_all(exp.Between):
            if isinstance(interval_join.this, exp.Column) and interval_join.this.name.lower() == 'dm_date':
                interval_join.set('this', exp.cast(interval_join.this.copy(), 'TIMESTAMP(6)'))
    for identifier in tree.find_all(exp.Identifier):
        if identifier.name.lower() == 'year':
            identifier.set('quoted', True)
    for regex in list(tree.find_all(exp.RegexpLike)):
        regex.replace(exp.Anonymous(this='REGEXP', expressions=[regex.this.copy(), regex.expression.copy()]))
    for interval in tree.find_all(exp.Interval):
        if interval.args['unit'].name.upper() == 'MILLISECOND':
            if interval.this.name != '1':
                raise ValueError('Unreviewed Flink millisecond interval')
            interval.set('this', exp.Literal.string('0.001'))
            interval.set('unit', exp.Var(this='SECOND'))


def compile_query(model, engine, relations, sources):
    if engine not in _DIALECTS:
        raise ValueError(f"Unsupported engine: {engine}")
    if relations is None or sources is None:
        raise ValueError("Explicit relation and source mappings are required")
    sql, _, _ = _render(model["raw_sql"], relations, sources)
    tree = _parse(sql)
    if model["name"] == "crm_customer_mgmt":
        _flatten_customer_mgmt(tree)
    _expand_windows(tree)
    for case in tree.find_all(exp.Case):
        if isinstance(case.this, exp.Column) and case.this.name.lower() == 't_is_cash':
            for branch in case.args.get('ifs', []):
                if isinstance(branch.this, exp.Boolean):
                    branch.set('this', exp.Literal.number(1 if branch.this.this else 0))

    for node in list(tree.find_all(exp.TsOrDsToDate)):
        fmt = node.args.get("format")
        if fmt is None:
            node.replace(exp.cast(node.this.copy(), "DATE"))
        elif fmt.this == "%Y%mstrict%dstrict":
            if engine == "odps":
                parsed = exp.Anonymous(
                    this="TO_DATE", expressions=[node.this.copy(), exp.Literal.string("yyyymmdd")]
                )
                node.replace(exp.cast(parsed, "DATE"))
            elif engine == "systemx":
                node.replace(exp.Anonymous(
                    this="TRY_TO_DATE", expressions=[node.this.copy(), exp.Literal.string("YYYYMMDD")]
                ))
            elif engine == "flink":
                node.replace(_flink_compact_date(node.this))
        else:
            raise ValueError(f"Unreviewed date format: {fmt.this}")

    if engine == "flink":
        _rewrite_flink(tree, model['name'])
    elif engine == "odps":
        owners = {'watches_history': 's1', 'holdings_history': 's1', 'fact_holdings': 's1',
                  'dim_account': 'a', 'fact_market_history': 's'}
        for join in tree.find_all(exp.Join):
            keys = join.args.get('using')
            if keys:
                owner = owners[model['name']]
                predicates = [exp.EQ(this=exp.column(key.name, table=owner),
                                     expression=exp.column(key.name, table=join.this.alias_or_name))
                              for key in keys]
                join.set('using', None)
                join.set('on', exp.and_(*predicates))
        for select in tree.find_all(exp.Select):
            cross = [join.this.alias_or_name for join in select.args.get('joins', [])
                     if str(join.args.get('kind', '')).upper() == 'CROSS']
            if cross:
                select.set('hint', exp.Hint(expressions=[exp.Anonymous(
                    this='MAPJOIN', expressions=[exp.column(name) for name in cross])]))
        # Spark STDDEV is sample-based; Hive/ODPS STDDEV is population-based.
        for node in list(tree.find_all(exp.Stddev)):
            node.replace(exp.StddevSamp(this=node.this.copy()))
    elif engine == "systemx":
        for node in list(tree.find_all(exp.ConcatWs)):
            separator, *values = node.expressions
            node.replace(exp.Anonymous(this="ARRAY_TO_STRING", expressions=[
                exp.Anonymous(this="ARRAY_CONSTRUCT_COMPACT", expressions=[value.copy() for value in values]),
                separator.copy(),
            ]))
        if model['name'] == 'dim_customer':
            _systemx_customer_forward_fill(tree)
        elif model['name'] in {'securities', 'financials'}:
            _systemx_company_lookup(tree)
        elif model['name'] == 'market_volatility':
            for stddev in tree.find_all(exp.Stddev, exp.StddevSamp):
                if isinstance(stddev.this, exp.Column) and stddev.this.name.lower() == 'daily_return':
                    stddev.set('this', exp.cast(stddev.this.copy(), 'DECIMAL(38, 24)'))
            for rank in tree.find_all(exp.Rank):
                key = rank.parent.args['order'].expressions[0]
                if key.this.name.lower() == 'return_volatility':
                    key.set('this', exp.cast(key.this.copy(), 'DECIMAL(38, 24)'))

    if engine == 'odps':
        generator = Hive().generator(pretty=True, unsupported_level=sqlglot.ErrorLevel.RAISE)
        generator.QUERY_HINTS = True
        return generator.generate(tree)
    return tree.sql(dialect=_DIALECTS[engine], pretty=True, unsupported_level=sqlglot.ErrorLevel.RAISE)
