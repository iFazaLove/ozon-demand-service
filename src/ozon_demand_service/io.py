import logging
import os
import re
from collections.abc import Iterator, Sequence
from datetime import date, datetime
from pathlib import Path
from tempfile import mkstemp
from typing import Any
from urllib.parse import quote
from uuid import uuid4

import boto3
import httpx
import pandas as pd
from botocore.config import Config
from botocore.exceptions import ClientError
from pyspark.sql import DataFrame, DataFrameReader, SparkSession
from pyspark.sql.types import StructType
from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import SQLAlchemyError

from .config import S3Config, SparkConfig

_LOG = logging.getLogger(__name__)
_IDENTIFIER = re.compile(r"[a-z_][a-z0-9_]{0,62}")
_TABLE_NAME = re.compile(r"[a-z_][a-z0-9_]{0,62}\.[a-z_][a-z0-9_]{0,62}")
_BUCKET = re.compile(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")
_MODES = {"error", "append", "overwrite", "ignore"}
_RELATION_KINDS = "('r', 'p', 'v', 'm', 'f')"
_LOCK_TIMEOUT = "5s"
_MAX_GET_BYTES = 64 * 1024**2

type Bound = int | str | date | datetime


def create_spark_session(config: SparkConfig) -> SparkSession:
    os.environ["SPARK_CONNECT_PROGRESS_BAR_ENABLED"] = (
        "1" if config.show_progress else "0"
    )
    return SparkSession.builder.remote(config.remote).getOrCreate()


def _quote_identifier(value: str) -> str:
    if not value or "\x00" in value or len(value.encode("utf-8")) > 63:
        raise ValueError(f"Invalid PostgreSQL identifier: {value!r}")
    return '"' + value.replace('"', '""') + '"'


def _quote_table(table: str) -> str:
    if not _TABLE_NAME.fullmatch(table):
        raise ValueError("Expected schema.table in lowercase snake_case")
    return ".".join(_quote_identifier(part) for part in table.split("."))


def _write_mode(mode: str) -> str:
    mode = mode.strip().lower()
    if mode == "errorifexists":
        mode = "error"
    if mode not in _MODES:
        raise ValueError(f"Unsupported write mode: {mode!r}")
    return mode


def _writable_schema(schema: str) -> None:
    if schema in {"source", "information_schema"} or schema.startswith("pg_"):
        raise PermissionError(f"IO writes and drops are disabled in schema {schema!r}")


def _confirm(target: str, *, confirmed: bool) -> bool:
    if confirmed:
        return True
    try:
        return input(f"Delete {target!r}? Type the exact target to confirm: ") == target
    except EOFError:
        return False


def _bound(value: Bound) -> tuple[str, int | datetime]:
    if isinstance(value, bool):
        raise TypeError("Boolean JDBC bounds are not supported")
    if isinstance(value, int):
        return str(value), value
    if isinstance(value, datetime):
        return value.isoformat(sep=" "), value
    if isinstance(value, date):
        return value.isoformat(), datetime.combine(value, datetime.min.time())
    if not isinstance(value, str):
        raise TypeError("JDBC bounds must be integers or ISO dates/timestamps")
    value = value.strip()
    if re.fullmatch(r"[+-]?\d+", value):
        return value, int(value)
    try:
        return value, datetime.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(
            "JDBC bounds must be integers or ISO dates/timestamps"
        ) from exc


class PostgresContext:
    """Работа с таблицами PostgreSQL через Spark JDBC и с метаданными через SQLAlchemy.

    Spark выполняет массовое чтение и запись DataFrame на стороне сервера.
    SQLAlchemy используется для каталога, DDL и финальной транзакции публикации.
    Оба подключения должны вести в одну физическую базу, хотя адреса могут
    различаться (например, localhost и postgres внутри Docker).

    Публичные методы:
        pwd() — текущая схема, или "/" при нахождении в корне.
        cd(target) — перейти в схему, корень или на уровень выше.
        ls(target=None) — перечислить схемы или отношения.
        du(target=None) — показать физические размеры таблиц и индексов.
        read(table, ...) — прочитать таблицу или представление как DataFrame.
        read_query(query, ...) — прочитать результат доверенного SQL-запроса.
        write(df, table, mode=...) — записать DataFrame с публикацией в транзакции.
        rm(target, recursive=False, confirm=False) — удалить таблицу или схему.

    Пути:
        "source.fbo_postings", "/source/fbo_postings" — полные имена.
        "fbo_postings" — имя относительно выбранной через cd() схемы.
        "/", ".", ".." — навигация по каталогу PostgreSQL.

    Запись:
        errorifexists (по умолчанию) — не изменять существующую таблицу.
        append — добавить строки; повторный запуск может добавить дубликаты.
        overwrite — заменить строки, сохранив структуру существующей таблицы.
        ignore — пропустить запись, если целевая таблица уже существует.
    """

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
            url.get_backend_name() != "postgresql"
            or not url.host
            or url.port is None
            or not 1 <= url.port <= 65535
            or not url.database
            or not url.username
            or url.password is None
        ):
            raise ValueError("Incomplete PostgreSQL JDBC URL")
        if (
            engine.url.get_backend_name() != "postgresql"
            or engine.url.database != url.database
        ):
            raise ValueError("Spark and SQLAlchemy must target the same database name")

        unsupported = set(url.query) - {"sslmode"}
        if unsupported:
            raise ValueError(f"Unsupported database URL options: {sorted(unsupported)}")
        host = (
            f"[{url.host}]"
            if ":" in url.host and not url.host.startswith("[")
            else url.host
        )
        self._jdbc_options = {
            "url": f"jdbc:postgresql://{host}:{url.port}/{quote(url.database, safe='')}",
            "user": url.username,
            "password": url.password,
            "driver": "org.postgresql.Driver",
        }
        if (sslmode := url.query.get("sslmode")) is not None:
            if not isinstance(sslmode, str) or sslmode not in {
                "disable",
                "allow",
                "prefer",
                "require",
                "verify-ca",
                "verify-full",
            }:
                raise ValueError("Invalid PostgreSQL sslmode")
            self._jdbc_options["sslmode"] = sslmode

    def _resolve_target(self, target: str | None) -> str | None:
        if target is None:
            return self._cwd
        target = target.strip()
        if not target:
            raise ValueError("Empty PostgreSQL path")
        if _TABLE_NAME.fullmatch(target):
            return target
        parts = [] if target.startswith("/") or self._cwd is None else [self._cwd]
        for part in target.split("/"):
            if part in {"", "."}:
                continue
            if part == "..":
                if parts:
                    parts.pop()
                continue
            if not _IDENTIFIER.fullmatch(part) or len(parts) == 2:
                raise ValueError(f"Invalid PostgreSQL path: {target!r}")
            parts.append(part)
        return ".".join(parts) or None

    def _table(self, target: str) -> str:
        table = self._resolve_target(target)
        if table is None or not _TABLE_NAME.fullmatch(table):
            raise ValueError("Expected schema.table or a table in the current schema")
        return table

    @staticmethod
    def _relation_kind(conn: Connection, table: str) -> str | None:
        schema, name = table.split(".")
        return conn.execute(
            text("""
                SELECT c.relkind
                FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = :schema AND c.relname = :name
            """),
            {"schema": schema, "name": name},
        ).scalar_one_or_none()

    @staticmethod
    def _validate_destination_columns(
        conn: Connection,
        table: str,
        columns: list[str],
        mode: str,
    ) -> None:
        schema, name = table.split(".")
        available = set(
            conn.execute(
                text("""
                SELECT a.attname
                FROM pg_catalog.pg_attribute a
                JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = :schema AND c.relname = :name
                  AND a.attnum > 0 AND NOT a.attisdropped
                  AND a.attgenerated = '' AND a.attidentity <> 'a'
            """),
                {"schema": schema, "name": name},
            ).scalars()
        )
        provided = set(columns)
        if provided - available:
            raise ValueError(
                f"Non-writable destination columns: {sorted(provided - available)}"
            )
        if mode == "overwrite" and available - provided:
            raise ValueError(
                f"Missing destination columns for overwrite: {sorted(available - provided)}"
            )

    def _check_scope(self, target: str | None) -> None:
        if target is None:
            return
        with self.engine.connect() as conn:
            if "." in target:
                if self._relation_kind(conn, target) not in {"r", "p", "v", "m", "f"}:
                    raise FileNotFoundError(target)
            else:
                exists = conn.execute(
                    text(
                        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = :schema)"
                    ),
                    {"schema": target},
                ).scalar_one()
                if not exists:
                    raise FileNotFoundError(target)

    @staticmethod
    def _scope(target: str | None) -> tuple[str, dict[str, str]]:
        if target is None:
            return (
                "LEFT(n.nspname, 3) <> 'pg_' AND n.nspname <> 'information_schema'",
                {},
            )
        schema, _, table = target.partition(".")
        if table:
            return "n.nspname = :schema AND c.relname = :table", {
                "schema": schema,
                "table": table,
            }
        return "n.nspname = :schema", {"schema": schema}

    def _metadata(
        self, query: str, params: dict[str, str] | None = None
    ) -> pd.DataFrame:
        with self.engine.connect() as conn:
            return pd.read_sql_query(text(query), conn, params=params or {})

    def _reader(self) -> DataFrameReader:
        return (
            self.spark.read.format("jdbc")
            .options(**self._jdbc_options)
            .option("fetchsize", self.config.jdbc_fetchsize)
        )

    def _partition_options(
        self,
        partition_column: str | None,
        bounds: tuple[Bound, Bound] | None,
    ) -> dict[str, str]:
        if (partition_column is None) != (bounds is None):
            raise ValueError("partition_column and bounds must be specified together")
        if partition_column is None or bounds is None:
            return {}
        if not _IDENTIFIER.fullmatch(partition_column):
            raise ValueError("partition_column must be a lowercase column name")
        if len(bounds) != 2:
            raise ValueError("Expected exactly two JDBC bounds")
        lower, lo = _bound(bounds[0])
        upper, hi = _bound(bounds[1])
        if type(lo) is not type(hi):
            raise ValueError("JDBC bounds must have the same kind")
        try:
            reversed_bounds = lo > hi
        except TypeError as exc:
            raise ValueError("JDBC timestamps must use compatible time zones") from exc
        if reversed_bounds:
            raise ValueError("lowerBound must not exceed upperBound")
        return {
            "partitionColumn": partition_column,
            "lowerBound": lower,
            "upperBound": upper,
            "numPartitions": str(self.config.jdbc_partitions),
        }

    def pwd(self) -> str:
        return f"/{self._cwd}" if self._cwd else "/"

    def cd(self, target: str) -> None:
        scope = self._resolve_target(target)
        if scope is not None and "." in scope:
            raise NotADirectoryError(scope)
        self._check_scope(scope)
        self._cwd = scope

    def ls(self, target: str | None = None) -> list[str]:
        scope = self._resolve_target(None if target == "" else target)
        self._check_scope(scope)
        if scope is None:
            df = self._metadata("""
                SELECT schema_name AS name
                FROM information_schema.schemata
                WHERE LEFT(schema_name, 3) <> 'pg_'
                  AND schema_name <> 'information_schema'
                ORDER BY schema_name
            """)
        else:
            condition, params = self._scope(scope)
            df = self._metadata(
                f"""
                SELECT n.nspname || '.' || c.relname AS name
                FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                WHERE c.relkind IN {_RELATION_KINDS} AND ({condition})
                ORDER BY name
                """,
                params,
            )
        return df["name"].tolist()

    def du(self, target: str | None = None) -> pd.DataFrame:
        scope = self._resolve_target(None if target == "" else target)
        self._check_scope(scope)
        condition, params = self._scope(scope)
        return self._metadata(
            f"""
            SELECT n.nspname AS schema_name,
                   c.relname AS table_name,
                   pg_table_size(c.oid) AS table_bytes,
                   pg_indexes_size(c.oid) AS index_bytes,
                   pg_total_relation_size(c.oid) AS total_bytes,
                   pg_size_pretty(pg_total_relation_size(c.oid)) AS total_size
            FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE c.relkind IN ('r', 'p', 'm') AND ({condition})
            ORDER BY total_bytes DESC, schema_name, table_name
            """,
            params,
        )

    def read(
        self,
        table: str,
        *,
        partition_column: str | None = None,
        bounds: tuple[Bound, Bound] | None = None,
    ) -> DataFrame:
        name = _quote_table(self._table(table))
        options = self._partition_options(partition_column, bounds)
        return self._reader().option("dbtable", name).options(**options).load()

    def read_query(
        self,
        query: str,
        *,
        partition_column: str | None = None,
        bounds: tuple[Bound, Bound] | None = None,
    ) -> DataFrame:
        query = query.strip().removesuffix(";").strip()
        if not query:
            raise ValueError("Empty SQL query")
        options = self._partition_options(partition_column, bounds)
        reader = self._reader()
        if options:
            return (
                reader.option("dbtable", f"({query}) AS _io_query")
                .options(**options)
                .load()
            )
        return reader.option("query", query).load()

    def write(
        self,
        df: DataFrame,
        table: str,
        *,
        mode: str = "error",
    ) -> None:
        table = self._table(table)
        schema, name = table.split(".")
        _writable_schema(schema)
        mode = _write_mode(mode)
        columns = df.columns
        if not columns or len(set(columns)) != len(columns):
            raise ValueError("DataFrame must have non-empty, unique column names")
        column_sql = ", ".join(_quote_identifier(col) for col in columns)
        destination = _quote_table(table)
        stage = _quote_table(f"{schema}._io_stage_{uuid4().hex}")

        with self.engine.begin() as conn:
            kind = self._relation_kind(conn, table)
            if kind is not None:
                if mode == "error":
                    raise FileExistsError(table)
                if mode == "ignore":
                    return
                if kind not in {"r", "p"}:
                    raise ValueError(
                        "Destination must be a regular or partitioned table"
                    )
            conn.exec_driver_sql(
                f"CREATE SCHEMA IF NOT EXISTS {_quote_identifier(schema)}"
            )

        try:
            (
                df.write.format("jdbc")
                .options(**self._jdbc_options)
                .option("dbtable", stage)
                .option("batchsize", self.config.jdbc_batchsize)
                .option("numPartitions", self.config.jdbc_partitions)
                .mode("error")
                .save()
            )
            with self.engine.begin() as conn:
                conn.exec_driver_sql(f"SET LOCAL lock_timeout = '{_LOCK_TIMEOUT}'")
                kind = self._relation_kind(conn, table)
                if kind is None:
                    conn.exec_driver_sql(
                        f"ALTER TABLE {stage} RENAME TO {_quote_identifier(name)}"
                    )
                    return
                if mode == "errorifexists":
                    raise FileExistsError(table)
                if mode == "ignore":
                    return
                if kind not in {"r", "p"}:
                    raise ValueError(
                        "Destination must be a regular or partitioned table"
                    )
                lock = (
                    "ACCESS EXCLUSIVE" if mode == "overwrite" else "SHARE ROW EXCLUSIVE"
                )
                conn.exec_driver_sql(f"LOCK TABLE {destination} IN {lock} MODE")
                self._validate_destination_columns(conn, table, columns, mode)
                if mode == "overwrite":
                    conn.exec_driver_sql(f"TRUNCATE TABLE {destination} RESTRICT")
                conn.exec_driver_sql(
                    f"INSERT INTO {destination} ({column_sql}) "
                    f"SELECT {column_sql} FROM {stage}"
                )
        finally:
            try:
                with self.engine.begin() as conn:
                    conn.exec_driver_sql(f"SET LOCAL lock_timeout = '{_LOCK_TIMEOUT}'")
                    conn.exec_driver_sql(f"DROP TABLE IF EXISTS {stage} RESTRICT")
            except SQLAlchemyError:
                _LOG.warning(
                    "Could not clean up intermediate table %s", stage, exc_info=True
                )

    def rm(
        self,
        target: str,
        *,
        recursive: bool = False,
        confirm: bool = False,
    ) -> bool:
        scope = self._resolve_target(target)

        if scope is None:
            raise ValueError("Cannot delete database root")

        schema = scope.split(".")[0]
        _writable_schema(schema)

        if "." in scope:
            if recursive:
                raise ValueError("Recursive deletion is only supported for schemas")

            query = f"DROP TABLE {_quote_table(scope)} RESTRICT"
        else:
            behaviour = "CASCADE" if recursive else "RESTRICT"
            query = f"DROP SCHEMA {_quote_identifier(scope)} {behaviour}"

        if not _confirm(scope, confirmed=confirm):
            return False

        with self.engine.begin() as conn:
            conn.exec_driver_sql(f"SET LOCAL lock_timeout = '{_LOCK_TIMEOUT}'")
            conn.exec_driver_sql(query)

        if self._cwd == scope:
            self._cwd = None

        return True


def _s3_path(path: str) -> tuple[str, str]:
    if path.startswith("s3://"):
        path = path[5:]
    else:
        path = path.removeprefix("/")

    bucket, _, key = path.partition("/")
    if (
        not _BUCKET.fullmatch(bucket)
        or ".." in bucket
        or re.fullmatch(r"\d+\.\d+\.\d+\.\d+", bucket)
    ):
        raise ValueError(f"Invalid S3 bucket name: {bucket!r}")
    parts = key.rstrip("/").split("/") if key else []
    if (
        any(part in {"", ".", ".."} for part in parts)
        or key.endswith("//")
        or any(ch in key for ch in "\\?#%*[]{}")
        or any(ord(ch) < 32 or ord(ch) == 127 for ch in key)
        or len(key.encode("utf-8")) > 1024
    ):
        raise ValueError(f"Unsupported S3 key: {key!r}")
    return bucket, key


def _s3_object(path: str) -> tuple[str, str]:
    bucket, key = _s3_path(path)
    if not key or key.endswith("/"):
        raise ValueError("Expected an object key, not a bucket or a prefix")
    return bucket, key


def _s3_prefix(path: str) -> tuple[str, str]:
    bucket, key = _s3_path(path)
    return bucket, f"{key.rstrip('/')}/" if key else ""


def _s3_format(fmt: str, options: dict[str, Any]) -> str:
    fmt = fmt.strip()
    if not fmt:
        raise ValueError("Spark file format is required")
    reserved = {
        key for key in options if key.lower() in {"path", "paths", "format", "mode"}
    }
    if reserved:
        raise ValueError(f"Use explicit path/format/mode arguments: {sorted(reserved)}")
    return fmt


class S3Context:
    """Доступ к объектному хранилищу SeaweedFS или другому S3-совместимому API.

    Spark/S3A читает и записывает DataFrame напрямую на стороне Spark-сервера.
    boto3 на стороне вызывающего Python-процесса управляет обычными объектами.
    Все методы принимают полные пути s3://bucket/key; внутренне Spark получает
    s3a://bucket/key. Папки — префиксы ключей, создавать их заранее не нужно.
    Используется безопасный поднабор ключей без ".", "..", двойных слешей и
    спецсимволов, неоднозначных для Hadoop Path и S3.

    Публичные методы:
        ls(path=None, recursive=False) — список buckets, объектов и префиксов.
        du(path=None) — количество объектов и суммарный размер bucket/префикса.
        stat(path) — метаданные отдельного объекта.
        put(path, content, overwrite=False) — записать небольшой объект из bytes.
        get(path, max_bytes=...) — получить небольшой объект в память.
        upload(local_path, path, overwrite=False) — загрузить файл с диска.
        download(path, local_path, overwrite=False) — скачать файл на диск.
        rm(path, recursive=False, confirm=False) — удалить объект или префикс.
        read(path, fmt=..., schema=..., **options) — прочитать Spark DataFrame.
        write(df, path, fmt=..., mode=..., partition_by=...) — сохранить DataFrame.
        close() — закрыть HTTP-клиент boto3, не останавливая Spark.

    Все методы принимают пути /bucket/key или bucket/key.
    Также поддерживается формат s3://bucket/key.
    Внутренне Spark использует s3a://bucket/key.
    """

    def __init__(
        self, spark: SparkSession, config: S3Config, *, default_overwrite: bool = True
    ) -> None:
        self.spark = spark
        self._default_overwrite = default_overwrite
        self._client = boto3.client(
            "s3",
            endpoint_url=config.endpoint_url,
            aws_access_key_id=config.access_key_id,
            aws_secret_access_key=config.secret_access_key,
            region_name=config.region,
            config=Config(
                s3={"addressing_style": "path"},
                retries={"mode": "standard", "total_max_attempts": 5},
                connect_timeout=10,
                read_timeout=60,
            ),
        )
        self._filer_url = config.filer_url.rstrip("/")

    def _pages(
        self,
        bucket: str,
        prefix: str,
        *,
        recursive: bool = True,
    ) -> Iterator[dict[str, Any]]:
        kwargs = {"Bucket": bucket, "Prefix": prefix}
        if not recursive:
            kwargs["Delimiter"] = "/"
        yield from self._client.get_paginator("list_objects_v2").paginate(**kwargs)

    def _object_exists(self, bucket: str, key: str) -> bool:
        try:
            self._client.head_object(Bucket=bucket, Key=key)
        except ClientError as exc:
            if exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode") == 404:
                return False
            raise

        return True

    def _require_absent(self, path: str, bucket: str, key: str) -> None:
        if self._object_exists(bucket, key):
            raise FileExistsError(path)

    def close(self) -> None:
        self._client.close()

    def ls(self, path: str | None = None, *, recursive: bool = False) -> list[str]:
        if path in (None, "", "/"):
            if recursive:
                raise ValueError("Specify a bucket or prefix for recursive listing")
            return sorted(
                f"/{bucket['Name']}/"
                for bucket in self._client.list_buckets()["Buckets"]
            )
        bucket, prefix = _s3_prefix(path)
        result: set[str] = set()
        for page in self._pages(bucket, prefix, recursive=recursive):
            result.update(
                f"/{bucket}/{item['Prefix']}" for item in page.get("CommonPrefixes", [])
            )
            result.update(
                f"/{bucket}/{item['Key']}"
                for item in page.get("Contents", [])
                if item["Key"] != prefix
            )
        return sorted(result)

    def du(self, path: str | None = None) -> pd.DataFrame:
        paths = self.ls() if path in (None, "", "/") else [path]
        rows = []
        for parent in paths:
            bucket, prefix = _s3_prefix(parent)
            count = size = 0
            for page in self._pages(bucket, prefix):
                for item in page.get("Contents", []):
                    if item["Key"] == prefix and item["Size"] == 0:
                        continue
                    count += 1
                    size += int(item["Size"])
            rows.append(
                {
                    "path": f"/{bucket}/{prefix}",
                    "object_count": count,
                    "total_bytes": size,
                }
            )
        return pd.DataFrame(rows, columns=["path", "object_count", "total_bytes"])

    def stat(self, path: str) -> dict[str, Any]:
        bucket, key = _s3_object(path)
        info = self._client.head_object(Bucket=bucket, Key=key)
        return {
            "path": f"/{bucket}/{key}",
            "size_bytes": info["ContentLength"],
            "last_modified": info.get("LastModified"),
            "etag": info.get("ETag"),
            "content_type": info.get("ContentType"),
        }

    def put(self, path: str, content: bytes, *, overwrite: bool | None = None) -> None:
        if overwrite is None:
            overwrite = self._default_overwrite
        bucket, key = _s3_object(path)
        if not isinstance(content, bytes):
            raise TypeError("content must be bytes")
        kwargs = {} if overwrite else {"IfNoneMatch": "*"}
        try:
            self._client.put_object(Bucket=bucket, Key=key, Body=content, **kwargs)
        except ClientError as exc:
            if (
                not overwrite
                and exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
                == 412
            ):
                raise FileExistsError(path) from exc
            raise

    def get(self, path: str, *, max_bytes: int = _MAX_GET_BYTES) -> bytes:
        bucket, key = _s3_object(path)
        if (
            isinstance(max_bytes, bool)
            or not isinstance(max_bytes, int)
            or max_bytes < 0
        ):
            raise ValueError("max_bytes must be a non-negative integer")
        response = self._client.get_object(Bucket=bucket, Key=key)
        body = response["Body"]
        try:
            if response["ContentLength"] > max_bytes:
                raise ValueError("Object exceeds max_bytes; use download()")
            content = body.read(max_bytes + 1)
            if len(content) > max_bytes:
                raise ValueError("Object exceeds max_bytes; use download()")
            if len(content) != response["ContentLength"]:
                raise OSError("Incomplete S3 object download")
            return content
        finally:
            body.close()

    def upload(
        self,
        local_path: str | Path,
        path: str,
        *,
        overwrite: bool | None = None,
    ) -> None:
        if overwrite is None:
            overwrite = self._default_overwrite
        bucket, key = _s3_object(path)
        local = Path(local_path).expanduser()
        if not local.is_file():
            raise FileNotFoundError(local)
        if not overwrite:
            self._require_absent(path, bucket, key)
        self._client.upload_file(str(local), bucket, key)

    def download(
        self,
        path: str,
        local_path: str | Path,
        *,
        overwrite: bool = False,
    ) -> None:
        bucket, key = _s3_object(path)
        local = Path(local_path).expanduser()
        if local.is_dir():
            raise IsADirectoryError(local)
        if not overwrite and (local.exists() or local.is_symlink()):
            raise FileExistsError(local)
        local.parent.mkdir(parents=True, exist_ok=True)
        fd, temp_name = mkstemp(prefix=".s3-download-", dir=local.parent)
        os.close(fd)
        temp = Path(temp_name)
        try:
            self._client.download_file(bucket, key, str(temp))
            if overwrite:
                os.replace(temp, local)
            else:
                os.link(temp, local)
        finally:
            temp.unlink(missing_ok=True)

    def rm(
        self,
        path: str,
        *,
        recursive: bool = False,
        confirm: bool = False,
    ) -> bool:
        bucket, key = _s3_path(path)

        if not key:
            raise ValueError("Cannot delete bucket root")

        if not recursive:
            target = f"/{bucket}/{key}"

            if key.endswith("/"):
                raise IsADirectoryError(target)

            if not self._object_exists(bucket, key):
                result = self._client.list_objects_v2(
                    Bucket=bucket,
                    Prefix=f"{key}/",
                    MaxKeys=1,
                )

                if result.get("Contents"):
                    raise IsADirectoryError(f"{target}: use recursive=True")

                raise FileNotFoundError(target)

            if not _confirm(target, confirmed=confirm):
                return False

            self._client.delete_object(Bucket=bucket, Key=key)

            if self._object_exists(bucket, key):
                raise RuntimeError(f"Object was not deleted: {target}")

            return True

        prefix = f"{key.rstrip('/')}/"
        target = f"/{bucket}/{prefix}"

        if not _confirm(target, confirmed=confirm):
            return False

        previous = set()

        versioning = self._client.get_bucket_versioning(Bucket=bucket)

        if versioning.get("Status") in {"Enabled", "Suspended"}:
            raise ValueError("Filer cleanup requires an unversioned bucket")

        while True:
            page = self._client.list_objects_v2(
                Bucket=bucket,
                Prefix=prefix,
                MaxKeys=1000,
            )

            keys = {item["Key"] for item in page.get("Contents", [])}

            if not keys:
                response = httpx.delete(
                    f"{self._filer_url}/buckets/{bucket}/{quote(prefix, safe='/')}",
                    params={"recursive": "true"},
                    timeout=60.0,
                )

                if response.status_code != 404:
                    response.raise_for_status()

                parent = prefix.rstrip("/").rpartition("/")[0]

                if target in self.ls(f"/{bucket}/{parent}"):
                    raise RuntimeError(f"Directory was not deleted: {target}")

                return True

            if keys & previous:
                raise RuntimeError(f"Deletion did not complete: {target}")

            response = self._client.delete_objects(
                Bucket=bucket,
                Delete={
                    "Objects": [{"Key": key} for key in keys],
                    "Quiet": True,
                },
            )

            if errors := response.get("Errors"):
                raise RuntimeError(f"S3 deletion failed: {errors}")

            previous = keys

    def read(
        self,
        path: str,
        *,
        fmt: str = "parquet",
        schema: str | StructType | None = None,
        **options: Any,
    ) -> DataFrame:
        bucket, key = _s3_path(path)
        reader = self.spark.read.format(_s3_format(fmt, options)).options(**options)
        if schema is not None:
            reader = reader.schema(schema)
        return reader.load(f"s3a://{bucket}/{key}")

    def write(
        self,
        df: DataFrame,
        path: str,
        *,
        fmt: str = "parquet",
        mode: str | None = None,
        partition_by: str | Sequence[str] | None = None,
        **options: Any,
    ) -> None:
        if mode is None:
            mode = "overwrite" if self._default_overwrite else "error"
        bucket, key = _s3_path(path)
        if not key:
            raise ValueError("Dataset prefix is required; cannot write to bucket root")
        writer = (
            df.write.format(_s3_format(fmt, options))
            .options(**options)
            .mode(_write_mode(mode))
        )
        if partition_by is not None:
            columns = (
                [partition_by] if isinstance(partition_by, str) else list(partition_by)
            )
            if (
                not columns
                or len(set(columns)) != len(columns)
                or not set(columns) <= set(df.columns)
            ):
                raise ValueError("partition_by must contain unique existing columns")
            writer = writer.partitionBy(*columns)
        writer.save(f"s3a://{bucket}/{key}")
