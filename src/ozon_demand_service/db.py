from sqlalchemy import create_engine
from sqlalchemy.engine import Engine
from sqlalchemy.orm import DeclarativeBase


def create_db_engine(database_url: str) -> Engine:
    return create_engine(
        url=database_url,
        pool_pre_ping=True,
    )


class Base(DeclarativeBase):
    pass
