from pglast import ast, parse_sql
from pglast.enums import A_Expr_Kind, SQLValueFunctionOp
from pglast.parser import ParseError
from pglast.stream import RawStream


class QueryValidationError(ValueError):
    pass


# Only these PostgreSQL expressions are needed for log analysis. Unknown nodes
# fail closed, including writable CTEs, table functions, and custom operators.
_ALLOWED_NODES = {
    "A_ArrayExpr",
    "A_Const",
    "A_Expr",
    "A_Indices",
    "A_Indirection",
    "A_Star",
    "Alias",
    "BitString",
    "Boolean",
    "BooleanTest",
    "BoolExpr",
    "CaseExpr",
    "CaseWhen",
    "CoalesceExpr",
    "CollateClause",
    "ColumnRef",
    "CommonTableExpr",
    "Float",
    "FuncCall",
    "GroupingFunc",
    "GroupingSet",
    "Integer",
    "JoinExpr",
    "MinMaxExpr",
    "NamedArgExpr",
    "NullTest",
    "RangeSubselect",
    "RangeVar",
    "ResTarget",
    "SQLValueFunction",
    "SelectStmt",
    "SortBy",
    "String",
    "SubLink",
    "TypeCast",
    "TypeName",
    "WindowDef",
    "WithClause",
}
_ALLOWED_FUNCTIONS = {
    "abs",
    "array_agg",
    "avg",
    "btrim",
    "ceil",
    "ceiling",
    "char",
    "char_length",
    "coalesce",
    "concat",
    "concat_ws",
    "count",
    "cume_dist",
    "date",
    "date_part",
    "date_trunc",
    "datetime",
    "dense_rank",
    "extract",
    "first_value",
    "floor",
    "format",
    "greatest",
    "group_concat",
    "hex",
    "ifnull",
    "iif",
    "instr",
    "json_array_length",
    "json_extract",
    "json_type",
    "json_valid",
    "julianday",
    "lag",
    "last_value",
    "lead",
    "least",
    "length",
    "lower",
    "ltrim",
    "max",
    "median",
    "min",
    "nth_value",
    "ntile",
    "nullif",
    "percent_rank",
    "percentile_cont",
    "percentile_disc",
    "printf",
    "rank",
    "regexp_replace",
    "replace",
    "round",
    "row_number",
    "rtrim",
    "sign",
    "split_part",
    "stddev",
    "stddev_pop",
    "stddev_samp",
    "strftime",
    "string_agg",
    "substr",
    "substring",
    "sum",
    "time",
    "to_char",
    "total",
    "trim",
    "typeof",
    "unicode",
    "unixepoch",
    "upper",
    "var_pop",
    "var_samp",
    "variance",
}
_ALLOWED_TYPES = {
    "bool",
    "bpchar",
    "bytea",
    "date",
    "float4",
    "float8",
    "int2",
    "int4",
    "int8",
    "interval",
    "json",
    "jsonb",
    "numeric",
    "text",
    "time",
    "timestamp",
    "timestamptz",
    "timetz",
    "uuid",
    "varchar",
}
_ALLOWED_OPERATORS = {
    "=",
    "<>",
    "!=",
    "<",
    ">",
    "<=",
    ">=",
    "+",
    "-",
    "*",
    "/",
    "%",
    "^",
    "||",
    "~",
    "!~",
    "~*",
    "!~*",
    "~~",
    "!~~",
    "~~*",
    "!~~*",
    "->",
    "->>",
    "#>",
    "#>>",
    "@>",
    "<@",
    "?",
    "?|",
    "?&",
    "BETWEEN",
    "NOT BETWEEN",
    "BETWEEN SYMMETRIC",
    "NOT BETWEEN SYMMETRIC",
}
_ALLOWED_TIME_VALUES = {
    SQLValueFunctionOp.SVFOP_CURRENT_DATE,
    SQLValueFunctionOp.SVFOP_CURRENT_TIME,
    SQLValueFunctionOp.SVFOP_CURRENT_TIME_N,
    SQLValueFunctionOp.SVFOP_CURRENT_TIMESTAMP,
    SQLValueFunctionOp.SVFOP_CURRENT_TIMESTAMP_N,
    SQLValueFunctionOp.SVFOP_LOCALTIME,
    SQLValueFunctionOp.SVFOP_LOCALTIME_N,
    SQLValueFunctionOp.SVFOP_LOCALTIMESTAMP,
    SQLValueFunctionOp.SVFOP_LOCALTIMESTAMP_N,
}


class _QueryValidator:
    def __init__(self, allowed_tables: set[str], schema: str, postgres: bool):
        self.allowed_tables = allowed_tables
        self.schema = schema
        self.postgres = postgres
        self.has_table = False

    def __call__(self, statement: ast.SelectStmt):
        pending = [(statement, frozenset())]
        while pending:
            node, cte_names = pending.pop()
            if isinstance(node, tuple):
                pending.extend(
                    (item, cte_names)
                    for item in node
                    if isinstance(item, (ast.Node, tuple))
                )
                continue
            self.validate(node, cte_names)
            skip_with = False
            if isinstance(node, ast.SelectStmt) and node.withClause:
                ctes = node.withClause.ctes or ()
                all_names = cte_names | frozenset(cte.ctename for cte in ctes)
                visible = all_names if node.withClause.recursive else cte_names
                for cte in ctes:
                    pending.append((cte, visible))
                    visible = visible | {cte.ctename}
                cte_names = all_names
                skip_with = True
            for member in node:
                if skip_with and member == "withClause":
                    continue
                value = getattr(node, member)
                if isinstance(value, (ast.Node, tuple)):
                    pending.append((value, cte_names))

    def validate(self, node: ast.Node, cte_names: frozenset[str]):
        if type(node).__name__ not in _ALLOWED_NODES:
            raise QueryValidationError("This SQL expression is not supported.")

        if isinstance(node, ast.SelectStmt) and (node.intoClause or node.lockingClause):
            raise QueryValidationError("Only read-only SELECT queries are allowed.")
        if isinstance(node, ast.RangeVar):
            if node.catalogname or node.schemaname not in (None, self.schema):
                raise QueryValidationError("Query references a disallowed schema.")
            if node.schemaname is None and node.relname in cte_names:
                return
            if node.relname not in self.allowed_tables:
                raise QueryValidationError(
                    "Query references tables outside this log group."
                )
            node.schemaname = self.schema
            self.has_table = True
        if isinstance(node, ast.FuncCall):
            names = [part.sval for part in node.funcname or ()]
            if (
                not names
                or names[-1] not in _ALLOWED_FUNCTIONS
                or (len(names) > 1 and names[:-1] != ["pg_catalog"])
            ):
                raise QueryValidationError("Query uses an unsupported function.")
            if self.postgres:
                node.funcname = (
                    ast.String(sval="pg_catalog"),
                    ast.String(sval=names[-1]),
                )
        if isinstance(node, ast.TypeName):
            names = [part.sval for part in node.names or ()]
            if (
                not names
                or names[-1] not in _ALLOWED_TYPES
                or (len(names) > 1 and names[:-1] != ["pg_catalog"])
                or node.pct_type
                or node.setof
            ):
                raise QueryValidationError("Query uses an unsupported type.")
            if self.postgres:
                node.names = (ast.String(sval="pg_catalog"), ast.String(sval=names[-1]))
        if isinstance(node, ast.A_Expr):
            names = [part.sval for part in node.name or ()]
            if len(names) != 1 or names[0] not in _ALLOWED_OPERATORS:
                raise QueryValidationError("Query uses an unsupported operator.")
            if self.postgres and node.kind in (
                A_Expr_Kind.AEXPR_OP,
                A_Expr_Kind.AEXPR_OP_ANY,
                A_Expr_Kind.AEXPR_OP_ALL,
            ):
                node.name = (ast.String(sval="pg_catalog"), ast.String(sval=names[0]))
        if (
            isinstance(node, ast.SQLValueFunction)
            and node.op not in _ALLOWED_TIME_VALUES
        ):
            raise QueryValidationError("Query uses an unsupported value expression.")
        if isinstance(node, ast.CollateClause):
            raise QueryValidationError("Custom collations are not supported.")


def prepare_query(
    sql: str, allowed_tables: set[str], schema: str, dialect: str, limit: int
) -> str:
    if dialect not in {"postgresql", "sqlite"}:
        raise QueryValidationError("This database does not support log queries.")
    if len(sql) > 32_000:
        raise QueryValidationError("SQL query is too long.")
    try:
        statements = parse_sql(sql)
    except ParseError as error:
        raise QueryValidationError("SQL query has invalid syntax.") from error
    if len(statements) != 1 or not isinstance(statements[0].stmt, ast.SelectStmt):
        raise QueryValidationError("Only a single SELECT statement is allowed.")

    statement = statements[0].stmt
    validator = _QueryValidator(allowed_tables, schema, dialect == "postgresql")
    validator(statement)
    if not validator.has_table:
        raise QueryValidationError(
            "Query must reference at least one table in this log group."
        )

    return f"SELECT * FROM ({RawStream()(statement)}) AS logdog_result LIMIT {limit}"
