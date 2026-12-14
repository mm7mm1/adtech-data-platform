"""Static rules for the BigQuery reference SQL (sql/bigquery/). Nothing here runs on BigQuery.

Every file must parse in sqlglot's BigQuery dialect, and the statements must keep the properties
the pipeline relies on there: partition pruning on every mutation, NUMERIC money, required
partition filters, and transactions that open, close and contain no DDL.
"""

from pathlib import Path

import pytest
import sqlglot
from sqlglot import exp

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


def constant_filter(node: exp.Expression | None, column: str) -> bool:
    """Whether `node` compares `column` with constants or parameters only: what BigQuery can prune on.

    `t.date = s.date` does not count; `t.date >= @since` and `date BETWEEN @start AND @end` do.
    """
    if node is None:
        return False
    for cmp in node.find_all(exp.EQ, exp.GT, exp.GTE, exp.LT, exp.LTE, exp.Between):
        sides = [cmp.this, *(cmp.args[k] for k in ("low", "high") if k in cmp.args)]
        if not isinstance(cmp, exp.Between):
            sides = [cmp.this, cmp.expression]
        columns = [s for s in sides if isinstance(s, exp.Column) and s.name == column]
        others = [s for s in sides if s not in columns]
        if columns and others and not any(o.find(exp.Column) for o in others):
            return True
    return False


def test_there_is_sql_to_check():
    assert len(FILES) >= 7


@pytest.mark.parametrize("path", FILES, ids=lambda p: p.name)
def test_every_file_parses_as_bigquery(path):
    assert statements(path)


def mutation_violations(stmts: list[exp.Expression], partitioned: dict[str, str]) -> list[str]:
    """Mutations of a partitioned table that do not filter its partitioning column."""
    found = []
    for stmt in stmts:
        if not isinstance(stmt, (exp.Delete, exp.Update, exp.Merge)):
            continue
        table = stmt.this if isinstance(stmt.this, exp.Table) else stmt.this.find(exp.Table)
        column = partitioned.get(f"{table.db}.{table.name}")
        if column is None:
            continue
        if isinstance(stmt, exp.Merge):
            if not constant_filter(stmt.args.get("on"), column):
                found.append(f"MERGE into {table.name}: ON lacks a constant {column} filter")
            for when in stmt.args["whens"].expressions:
                if when.args.get("source") and not constant_filter(when.args.get("condition"), column):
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
