import os
from dataclasses import dataclass, field
from typing import Self

from sqlalchemy.engine import URL, make_url


@dataclass(frozen=True, slots=True)
class SparkConfig:
    remote: str = field(repr=False)
    database_url: URL = field(repr=False)

    jdbc_fetchsize: int = 10_000
    jdbc_batchsize: int = 1_000
    jdbc_partitions: int = 4

    show_progress: bool = True

    def __post_init__(self) -> None:
        if self.database_url.get_backend_name() != "postgresql":
            raise ValueError("PostgreSQL database URL is required")

        if (
            min(
                self.jdbc_fetchsize,
                self.jdbc_batchsize,
                self.jdbc_partitions,
            )
            <= 0
        ):
            raise ValueError("JDBC parameters must be positive")

    @classmethod
    def from_env(cls) -> Self:
        database_url = make_url(os.environ["DATABASE_URL"])

        database_url = database_url.set(
            host=os.getenv("SPARK_DB_HOST", "postgres"),
            port=int(os.getenv("SPARK_DB_PORT", "5432")),
        )

        return cls(
            remote=os.getenv(
                "SPARK_REMOTE",
                "sc://127.0.0.1:15002",
            ),
            database_url=database_url,
            jdbc_fetchsize=int(os.getenv("SPARK_JDBC_FETCHSIZE", "10000")),
            jdbc_batchsize=int(os.getenv("SPARK_JDBC_BATCHSIZE", "1000")),
            jdbc_partitions=int(os.getenv("SPARK_JDBC_PARTITIONS", "4")),
            show_progress=(os.getenv("SPARK_CONNECT_PROGRESS_BAR_ENABLED", "1") == "1"),
        )
