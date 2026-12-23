"""Static rules for the BigQuery reference SQL (sql/bigquery/). Nothing here runs on BigQuery.

Every file must parse in sqlglot's BigQuery dialect, and the statements must keep the properties
the pipeline relies on there: partition pruning on every mutation, NUMERIC money, required
partition filters, and transactions that open, close and contain no DDL.
"""

from datetime import date
from pathlib import Path

import pytest
import sqlglot
from sqlglot import exp
from sqlglot.dialects.bigquery import BigQuery

SQL_DIR = Path(__file__).parent.parent / "sql" / "bigquery"
FILES = sorted(SQL_DIR.rglob("*.sql"))
MONEY = {"cost", "spend", "revenue", "cost_local", "cost_usd", "budget_usd"}


def statements(path: Path) -> list[exp.Expression]:
    return [s for s in sqlglot.parse(path.read_text(), read="bigquery") if s is not None]


def partitioned_tables() -> dict[str, str]:
    """table -> partitioning column, from the DDL file."""
    found = {}
    for stmt in statements(SQL_DIR / "ddl.sql"):
        props = stmt.args.get("properties")
        partition = (
            next((p for p in props.expressions if isinstance(p, exp.PartitionedByProperty)), None) if props else None
        )
        if partition is not None:
            found[stmt.this.this.sql("bigquery")] = partition.this.sql("bigquery")
    return found


def conjuncts(node: exp.Expression) -> list[exp.Expression]:
    """The terms of a top-level AND chain. A term under OR, or inside a subquery, cannot prune."""
    if isinstance(node, exp.Paren):
        return conjuncts(node.this)
    if isinstance(node, exp.And):
        return conjuncts(node.left) + conjuncts(node.right)
    return [node]


def constant_filter(node: exp.Expression | None, column: str, qualifier: str = "") -> bool:
    """Whether a top-level term of `node` compares `column` with constants or parameters only.

    That is what BigQuery can prune on: `t.date = s.date` does not count, nor does a filter under
    OR or in a subquery; `t.date >= @since` and `date BETWEEN @start AND @end` do. With a
    `qualifier` (the MERGE target's alias) the column must carry it, so a filter on the source
    side (`s.date >= @since`) does not pass for the target.
    """
    if node is None:
        return False
    if isinstance(node, exp.Where):
        node = node.this
    for cmp in conjuncts(node):
        if isinstance(cmp, exp.Between):
            sides = [cmp.this, cmp.args["low"], cmp.args["high"]]
        elif isinstance(cmp, (exp.EQ, exp.GT, exp.GTE, exp.LT, exp.LTE)):
            sides = [cmp.this, cmp.expression]
        else:
            continue
        columns = [x for x in sides if isinstance(x, exp.Column) and x.name == column and x.table == qualifier]
        others = [x for x in sides if x not in columns]
        if columns and others and not any(o.find(exp.Column, exp.Select) for o in others):
            return True
    return False


def test_there_is_sql_to_check():
    assert len(FILES) >= 7


@pytest.mark.parametrize("path", FILES, ids=lambda p: p.name)
def test_every_file_parses_as_bigquery(path):
    assert statements(path)


@pytest.mark.parametrize("path", FILES, ids=lambda p: p.name)
def test_no_reserved_word_names_a_column_unquoted(path):
    """sqlglot parses `rows INT64` and `AS at`; BigQuery reserves both words and would refuse them."""
    bare = [
        identifier.name
        for stmt in statements(path)
        for identifier in stmt.find_all(exp.Identifier)
        if not identifier.args.get("quoted") and identifier.name.lower() in BigQuery.Generator.RESERVED_KEYWORDS
    ]
    assert bare == []


def test_the_reference_merge_selects_what_the_adapter_stages():
    pytest.importorskip("google.cloud.bigquery")
    from adtech.bigquery import translate
    from adtech.transform.runner import MODELS, render

    def shape(select: exp.Expression) -> str:
        """The query without the project, comments and the spelling of the window's first date."""
        for table in select.find_all(exp.Table):
            table.set("catalog", None)
        for bound in [n for n in select.find_all(exp.GTE) if n.this.name == "date"]:
            bound.set("expression", exp.Parameter(this=exp.to_identifier("since")))
        text = select.sql("bigquery", comments=False, normalize=True)
        # The adapter writes a bare NULL, and wraps the plan line in NULLIF for DuckDB's sake.
        plan_line = "REGEXP_EXTRACT(p.campaign_name, 'PL[0-9]{4}')"
        return text.replace("CAST(NULL AS INT64)", "NULL").replace(f"NULLIF({plan_line}, '')", plan_line)

    model = next(m for m in MODELS if m.name == "silver_media_daily")
    staged = sqlglot.parse_one(translate(render(model, date(2026, 12, 1)), "p").sql, read="bigquery")
    merge = next(s for s in statements(SQL_DIR / "silver_media_daily_merge.sql") if isinstance(s, exp.Merge))
    assert shape(merge.args["using"].this) == shape(staged)


def mutation_violations(stmts: list[exp.Expression], partitioned: dict[str, str]) -> list[str]:
    """Mutations of a partitioned table that do not filter its partitioning column."""
    found = []
    for stmt in stmts:
        if isinstance(stmt, exp.Command) and any(
            word in stmt.sql("bigquery").upper() for word in ("DELETE", "UPDATE", "MERGE", "INSERT")
        ):
            # sqlglot leaves IF/BEGIN blocks unparsed: a mutation inside one cannot be checked.
            found.append(f"unparsed statement with a mutation: {stmt.sql('bigquery')[:60]}")
            continue
        if not isinstance(stmt, (exp.Delete, exp.Update, exp.Merge)):
            continue
        table = stmt.this if isinstance(stmt.this, exp.Table) else stmt.this.find(exp.Table)
        column = partitioned.get(f"{table.db}.{table.name}")
        if column is None:
            continue
        if isinstance(stmt, exp.Merge):
            alias = stmt.this.alias
            if not constant_filter(stmt.args.get("on"), column, alias):
                found.append(f"MERGE into {table.name}: ON lacks a constant {column} filter")
            for when in stmt.args["whens"].expressions:
                if when.args.get("source") and not constant_filter(when.args.get("condition"), column, alias):
                    found.append(f"MERGE into {table.name}: NOT MATCHED BY SOURCE without {column} deletes history")
        elif not constant_filter(stmt.args.get("where"), column):
            found.append(f"{type(stmt).__name__} on {table.name} without {column}")
    return found


def test_the_ddl_declares_the_partitioned_tables():
    assert partitioned_tables() == {
        "bronze.google_ads_campaign_daily": "date",
        "bronze.meta_campaign_daily": "date",
        "silver.media_daily": "date",
        "ops.run_log": "run_date",
    }


def test_the_rule_catches_an_unfiltered_mutation():
    bad = sqlglot.parse(
        "DELETE FROM bronze.meta_campaign_daily WHERE account_id = 'x';"
        "MERGE silver.media_daily AS t USING s ON t.date = s.date AND t.k = s.k "
        "WHEN NOT MATCHED BY SOURCE THEN DELETE;",
        read="bigquery",
    )
    assert len(mutation_violations([s for s in bad if s], partitioned_tables())) == 3


@pytest.mark.parametrize(
    "sql",
    [
        # The filter is on the source side only.
        "MERGE silver.media_daily AS t USING s ON s.date >= @since AND t.date = s.date "
        "WHEN NOT MATCHED BY SOURCE AND t.date >= @since THEN DELETE",
        # Under OR the filter does not prune.
        "DELETE FROM bronze.meta_campaign_daily WHERE account_id = 'x' OR date >= @start",
        # Inside a subquery it does not either.
        "DELETE FROM bronze.meta_campaign_daily WHERE account_id IN (SELECT account_id FROM x WHERE date >= @start)",
        # A mutation sqlglot cannot parse cannot be checked.
        "IF TRUE THEN DELETE FROM bronze.meta_campaign_daily WHERE TRUE; END IF",
    ],
)
def test_the_rule_does_not_accept_a_filter_that_cannot_prune(sql):
    stmts = [s for s in sqlglot.parse(sql, read="bigquery") if s]
    assert mutation_violations(stmts, partitioned_tables())


@pytest.mark.parametrize("path", FILES, ids=lambda p: p.name)
def test_every_mutation_of_a_partitioned_table_filters_its_partition_column(path):
    assert mutation_violations(statements(path), partitioned_tables()) == []


def test_money_is_numeric_and_partitioned_tables_require_a_filter():
    for stmt in statements(SQL_DIR / "ddl.sql"):
        name = stmt.this.this.sql("bigquery")
        for column in stmt.this.expressions:
            if column.name in MONEY:
                assert column.args["kind"].this == exp.DataType.Type.DECIMAL, f"{name}.{column.name} is not NUMERIC"
        props = stmt.args.get("properties")
        partitioned = props and any(isinstance(p, exp.PartitionedByProperty) for p in props.expressions)
        if partitioned and name.split(".")[0] in ("bronze", "silver"):
            assert "require_partition_filter=TRUE" in props.sql("bigquery"), f"{name} lacks require_partition_filter"


@pytest.mark.parametrize("path", FILES, ids=lambda p: p.name)
def test_transactions_close_and_hold_no_ddl(path):
    inside = False
    for stmt in statements(path):
        if isinstance(stmt, exp.Transaction):
            assert not inside, f"{path.name}: nested BEGIN TRANSACTION"
            inside = True
        elif isinstance(stmt, exp.Commit):
            assert inside, f"{path.name}: COMMIT without BEGIN"
            inside = False
        elif inside:
            assert not isinstance(stmt, (exp.Create, exp.Drop, exp.Alter)), f"{path.name}: DDL inside a transaction"
    assert not inside, f"{path.name}: transaction never committed"
