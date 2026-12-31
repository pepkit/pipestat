# DB Sepcific imports
import datetime
from typing import Any
from urllib.parse import quote_plus

from sqlmodel import Boolean, Float, Integer, SQLModel, String, and_, or_
from sqlmodel.sql.expression import Select, SelectOfScalar

from pipestat.exceptions import MissingConfigDataError


def construct_db_url(dbconf: dict[str, Any]) -> str:
    """Builds database URL from config settings.

    Args:
        dbconf: Database configuration dictionary.

    Returns:
        Database URL.

    Raises:
        MissingConfigDataError: If required configuration data is missing.
    """
    try:
        creds = dict(
            name=dbconf["name"],
            user=dbconf["user"],
            passwd=dbconf["password"],
            host=dbconf["host"],
            port=dbconf["port"],
            dialect=dbconf["dialect"],
            driver=dbconf["driver"],
        )  # driver = sqlite, mysql, postgresql, oracle, or mssql
    except KeyError as e:
        raise MissingConfigDataError(f"Could not determine database URL. Caught error: {str(e)}")
    parsed_creds = {k: quote_plus(str(v)) for k, v in creds.items()}
    return "{dialect}+{driver}://{user}:{passwd}@{host}:{port}/{name}".format(**parsed_creds)


def selection_filter(
    ORM: type[SQLModel],
    statement: Select | SelectOfScalar,
    filter_conditions: list[dict[str, str | list[str]]] | None = None,
    bool_operator: str | None = "AND",
) -> Select | SelectOfScalar:
    """Return filtered query based on condition.

    Args:
        ORM: SQLModel class for the table being queried.
        statement: Select statement to add the filter to, e.g. select(ORM).
        filter_conditions: List of filter conditions with structure:
            [{key: key, operator: operator, value: value}]
            Supported operators:
            - eq for ==
            - lt for <
            - ge for >=
            - in for in_
        bool_operator: Boolean operator for combining filter conditions.

    Returns:
        Query statement.
    """
    if bool_operator.lower() == "or":
        sqlmodel_operator = or_
    elif bool_operator.lower() == "and":
        sqlmodel_operator = and_
    else:
        # Create warning here
        sqlmodel_operator = and_

    if filter_conditions is not None:
        filter_list = []
        for filter_condition in filter_conditions:
            if list(filter_condition.keys()) != ["key", "operator", "value"]:
                raise ValueError(
                    "Filter conditions must be a dictionary with keys 'key', 'operator', and 'value'"
                )

            if isinstance(filter_condition["key"], list):
                if len(filter_condition["key"]) == 1:
                    column = getattr(ORM, filter_condition["key"][0], None)
                else:
                    column = get_nested_column(
                        getattr(ORM, filter_condition["key"][0], None),
                        filter_condition["key"][1:],
                    ).astext.cast(define_sqlalchemy_type(filter_condition["value"]))

            elif isinstance(filter_condition["key"], str):
                column = getattr(ORM, filter_condition["key"], None)

            else:
                raise ValueError("Filter condition key must be a string or list of strings")

            op = filter_condition["operator"]
            value = filter_condition["value"]
            if isinstance(value, datetime.datetime) and value.tzinfo is None:
                value = value.astimezone()  # timestamp columns are timezone-aware; read as local

            if column is None:
                raise ValueError(
                    f"Selected filter column does not exist: {filter_condition['key']}"
                )
            if op == "in":
                filt = column.in_(value if isinstance(value, list) else value.split(","))
            else:
                attr = next(
                    filter(lambda a: hasattr(column, a), [op, op + "_", f"__{op}__"]),
                    None,
                )
                if attr is None:
                    raise ValueError(f"Invalid filter operator: {op}")
                if value == "null":
                    value = None
                filt = getattr(column, attr)(value)
            filter_list.append(filt)

        statement = statement.where(sqlmodel_operator(*filter_list))

    return statement


def get_nested_column(ORM_column: Any, key_list: list[str]) -> Any:
    """Create statement for nested column in the database, column with json content inside.

    Args:
        ORM_column: Column attribute on the current ORM.
        key_list: List of keys, e.g. if the column contains a complex object.

    Returns:
        Expression for the nested value inside the column.
    """
    if len(key_list) == 1:
        return ORM_column[key_list[0]]
    else:
        return get_nested_column(ORM_column[key_list[0]], key_list[1:])


def define_sqlalchemy_type(value: Any) -> Any:
    """Determine the type of the column (record) and return the corresponding sqlalchemy type.

    Args:
        value: Value of the column.

    Returns:
        Sqlalchemy type.
    """
    if isinstance(value, (list, tuple)):
        value = value[0]
    if isinstance(value, int):
        return Integer
    elif isinstance(value, float):
        return Float
    elif isinstance(value, str):
        return String
    elif isinstance(value, bool):
        return Boolean
    else:
        raise ValueError(f"Value type {type(value)} not supported")
