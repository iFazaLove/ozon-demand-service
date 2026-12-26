import os
import re
from urllib.parse import quote

import pandas as pd
from pyspark.sql import DataFrame, DataFrameReader, SparkSession
from sqlalchemy import text
from sqlalchemy.engine import Engine

from .config import SparkConfig

_IDENTIFIER = re.compile(r"[a-z_][a-z0-9_]{0,62}")
_TABLE_NAME = re.compile(r"[a-z_][a-z0-9_]{0,62}\.[a-z_][a-z0-9_]{0,62}")


def _quote_table(table: str) -> str:
    if not _TABLE_NAME.fullmatch(table):
        raise ValueError("Expected table name in schema.table format")

    schema, name = table.split(".")

    return f'"{schema}"."{name}"'


def _relation_scope(
    target: str | None,
) -> tuple[str, dict[str, str]]:
    if target is None:
        return (
            """
            LEFT(n.nspname, 3) <> 'pg_'
            AND n.nspname <> 'information_schema'
            """,
            {},
        )

    schema, _, table = target.partition(".")

    condition = "n.nspname = :schema"
    params = {"schema": schema}

    if table:
        condition += " AND c.relname = :table"
        params["table"] = table

    return condition, params


def create_spark_session(
    config: SparkConfig,
) -> SparkSession:
    os.environ["SPARK_CONNECT_PROGRESS_BAR_ENABLED"] = (
        "1" if config.show_progress else "0"
    )

    return SparkSession.builder.remote(config.remote).getOrCreate()


class PostgresContext:
    def __init__(
        self,
        spark: SparkSession,
        config: SparkConfig,
        engine: Engine,
    ) -> None:
        self.spark = spark
        self.config = config
        self.engine = engine

        self._cwd: str | None = None

        url = config.database_url

        if (
            not url.host
            or url.port is None
            or not url.database
            or not url.username
            or url.password is None
        ):
            raise ValueError("Incomplete database URL")

        if (
            engine.url.get_backend_name() != "postgresql"
            or engine.url.database != url.database
        ):
            raise ValueError("Spark and SQLAlchemy must use the same database")

        jdbc_url = (
            f"jdbc:postgresql://{url.host}:{url.port}/{quote(url.database, safe='')}"
        )

        self._jdbc_options = {
            "url": jdbc_url,
            "user": url.username,
            "password": url.password,
            "driver": "org.postgresql.Driver",
        }

        unsupported = set(url.query) - {"sslmode"}

        if unsupported:
            raise ValueError(f"Unsupported database URL options: {unsupported}")

        sslmode = url.query.get("sslmode")

        if isinstance(sslmode, str):
            self._jdbc_options["sslmode"] = sslmode
        elif sslmode is not None:
            raise ValueError("Invalid sslmode")

    def _resolve_target(
        self,
        target: str | None,
    ) -> str | None:
        if target is None:
            return self._cwd

        target = target.strip()

        if _TABLE_NAME.fullmatch(target):
            return target

        parts = [] if target.startswith("/") or self._cwd is None else [self._cwd]

        for part in target.split("/"):
            if part in ("", "."):
                continue

            if part == "..":
                if parts:
                    parts.pop()
                continue

            if not _IDENTIFIER.fullmatch(part):
                raise ValueError(f"Invalid path component: {part}")

            if len(parts) == 2:
                raise ValueError("Cannot navigate beyond table level")

            parts.append(part)

        return ".".join(parts) or None

    def _metadata(
        self,
        query: str,
        **params: str,
    ) -> pd.DataFrame:
        with self.engine.connect() as conn:
            return pd.read_sql_query(
                text(query),
                conn,
                params=params,
            )

    def _reader(self) -> DataFrameReader:
        return (
            self.spark.read.format("jdbc")
            .options(**self._jdbc_options)
            .option(
                "fetchsize",
                self.config.jdbc_fetchsize,
            )
        )

    def pwd(self) -> str:
        return f"/{self._cwd}" if self._cwd else "/"

    def cd(self, target: str) -> None:
        scope = self._resolve_target(target)

        if scope is not None:
            if "." in scope:
                raise NotADirectoryError(scope)

            result = self._metadata(
                """
                SELECT nspname
                FROM pg_catalog.pg_namespace
                WHERE nspname = :schema
                """,
                schema=scope,
            )

            if result.empty:
                raise FileNotFoundError(scope)

        self._cwd = scope

    def ls(
        self,
        target: str | None = None,
    ) -> list[str]:
        scope = self._resolve_target(target)

        if scope is None:
            df = self._metadata("""
                SELECT schema_name AS name
                FROM information_schema.schemata
                WHERE LEFT(schema_name, 3) <> 'pg_'
                    AND schema_name <> 'information_schema'
                ORDER BY schema_name
            """)

        else:
            condition, params = _relation_scope(scope)

            df = self._metadata(
                f"""
                SELECT
                    n.nspname || '.' || c.relname AS name
                FROM pg_catalog.pg_class AS c
                JOIN pg_catalog.pg_namespace AS n
                    ON n.oid = c.relnamespace
                WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f')
                    AND ({condition})
                ORDER BY name
                """,
                **params,
            )

        return df["name"].tolist()

    def du(
        self,
        target: str | None = None,
    ) -> pd.DataFrame:
        scope = self._resolve_target(target)

        condition, params = _relation_scope(scope)

        return self._metadata(
            f"""
            SELECT
                n.nspname AS schema_name,
                c.relname AS table_name,
                pg_table_size(c.oid) AS table_bytes,
                pg_indexes_size(c.oid) AS index_bytes,
                pg_total_relation_size(c.oid) AS total_bytes,
                pg_size_pretty(
                    pg_total_relation_size(c.oid)
                ) AS total_size
            FROM pg_catalog.pg_class AS c
            JOIN pg_catalog.pg_namespace AS n
                ON n.oid = c.relnamespace
            WHERE c.relkind IN ('r', 'p', 'm')
                AND ({condition})
            ORDER BY total_bytes DESC
            """,
            **params,
        )

    def read(
        self,
        table: str,
        *,
        partition_column: str | None = None,
        bounds: tuple[int | str, int | str] | None = None,
    ) -> DataFrame:
        quoted_table = _quote_table(table)

        reader = self._reader().option(
            "dbtable",
            quoted_table,
        )

        if (partition_column is None) != (bounds is None):
            raise ValueError("partition_column and bounds must be specified together")

        if partition_column is not None and bounds is not None:
            reader = reader.options(
                partitionColumn=partition_column,
                lowerBound=str(bounds[0]),
                upperBound=str(bounds[1]),
                numPartitions=str(self.config.jdbc_partitions),
            )

        return reader.load()

    def read_query(self, query: str) -> DataFrame:
        query = query.strip().removesuffix(";").strip()

        if not query:
            raise ValueError("Empty SQL query")

        return self._reader().option("query", query).load()

    def write(
        self,
        df: DataFrame,
        table: str,
    ) -> None:
        quoted_table = _quote_table(table)
        schema = table.split(".")[0]

        with self.engine.begin() as conn:
            conn.exec_driver_sql(f'CREATE SCHEMA IF NOT EXISTS "{schema}"')

        (
            df.write.format("jdbc")
            .options(**self._jdbc_options)
            .option("dbtable", quoted_table)
            .option("batchsize", self.config.jdbc_batchsize)
            .option("numPartitions", self.config.jdbc_partitions)
            .mode("overwrite")
            .save()
        )

    def rm(self, table: str) -> bool:
        quoted_table = _quote_table(table)

        confirmation = input(
            f"Table '{table}' will be permanently deleted.\nType '{table}' to confirm: "
        )

        if confirmation.strip() != table:
            print("Deletion cancelled.")
            return False

        with self.engine.begin() as conn:
            conn.exec_driver_sql("SET LOCAL lock_timeout = '5s'")

            conn.exec_driver_sql(f"DROP TABLE {quoted_table} RESTRICT")

        print(f"Table '{table}' deleted.")
        return True
