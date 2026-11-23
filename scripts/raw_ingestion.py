"""Transactional COPY staging; preserve existing rows and reject key conflicts."""

from collections.abc import Iterable
from uuid import uuid4

from scripts.validate_dataset import DAILY_COLUMNS, PROFILE_COLUMNS


def load_raw(connection, customers: Iterable, daily: Iterable, schema="raw") -> dict:
    """Insert missing keys atomically; identical reruns are no-ops.

    Different values at an existing key are refused instead of silently replacing
    user data. No DELETE/TRUNCATE or additive conflict update is used.
    The caller owns the connection and outer transaction, if any.
    """
    from psycopg import sql

    result = {}
    with connection.transaction():
        with connection.cursor() as cur:
            cur.execute("SET LOCAL lock_timeout = '5s'")
            cur.execute("SET LOCAL statement_timeout = '300s'")
            cur.execute("SELECT pg_advisory_xact_lock(50502026)")
            # Protect conflict preflight from concurrent non-loader DML as well.
            cur.execute(
                sql.SQL("LOCK TABLE {}, {} IN SHARE ROW EXCLUSIVE MODE").format(
                    sql.Identifier(schema, "customers"),
                    sql.Identifier(schema, "daily_activity"),
                )
            )
            for table, columns, rows, keys in (
                ("customers", PROFILE_COLUMNS, customers, ("customer_id",)),
                (
                    "daily_activity",
                    DAILY_COLUMNS,
                    daily,
                    ("customer_id", "activity_date"),
                ),
            ):
                staging = f"batch_{uuid4().hex}"
                target = sql.Identifier(schema, table)
                temporary = sql.Identifier(staging)
                cols = sql.SQL(", ").join(map(sql.Identifier, columns))
                cur.execute(
                    sql.SQL(
                        "CREATE TEMP TABLE {} (LIKE {} INCLUDING ALL) ON COMMIT DROP"
                    ).format(temporary, target)
                )
                with cur.copy(
                    sql.SQL("COPY {} ({}) FROM STDIN").format(temporary, cols)
                ) as copy:
                    for row in rows:
                        copy.write_row(tuple(row))
                join = sql.SQL(" AND ").join(
                    sql.SQL("t.{} = s.{}").format(sql.Identifier(k), sql.Identifier(k))
                    for k in keys
                )
                measures = (
                    {"usage_minutes", "data_gb"} if table == "daily_activity" else set()
                )
                exact = [k for k in columns if k not in measures]
                left = sql.SQL(", ").join(
                    sql.SQL("t.{}").format(sql.Identifier(k)) for k in exact
                )
                right = sql.SQL(", ").join(
                    sql.SQL("s.{}").format(sql.Identifier(k)) for k in exact
                )
                differences = [
                    sql.SQL("ROW({}) IS DISTINCT FROM ROW({})").format(left, right)
                ]
                for key in sorted(measures):
                    differences.append(
                        sql.SQL(
                            "abs(t.{} - s.{}) > greatest(1e-9, abs(s.{}) * 1e-12)"
                        ).format(
                            sql.Identifier(key),
                            sql.Identifier(key),
                            sql.Identifier(key),
                        )
                    )
                cur.execute(
                    sql.SQL(
                        "SELECT 1 FROM {} t JOIN {} s ON {} " "WHERE {} LIMIT 1"
                    ).format(target, temporary, join, sql.SQL(" OR ").join(differences))
                )
                if cur.fetchone():
                    raise ValueError(
                        f"Existing {schema}.{table} key has different values; "
                        "no changes committed"
                    )
                cur.execute(sql.SQL("SELECT count(*) FROM {}").format(temporary))
                result[f"{table}_input"] = cur.fetchone()[0]
                cur.execute(
                    sql.SQL(
                        "INSERT INTO {} ({}) SELECT {} FROM {} "
                        "ON CONFLICT ({}) DO NOTHING"
                    ).format(
                        target,
                        cols,
                        cols,
                        temporary,
                        sql.SQL(", ").join(map(sql.Identifier, keys)),
                    )
                )
                result[f"{table}_inserted"] = cur.rowcount
    return result
