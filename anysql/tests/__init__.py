"""
Simple UnitTests for AnySQL
"""
from .. import AsyncDatabase, Database

#** Variables **#
__all__ = [
    'EscapeTests',
    'MysqlTests',
    'AsyncMysqlTests',
    'PostgresTests',
    'AsyncPostgresTests',
    'SqliteTests',
    'AsyncSqliteTests',
]

#** Imports **#
from .escape import EscapeTests
from .mysql import MysqlTests, AsyncMysqlTests
from .postgres import PostgresTests, AsyncPostgresTests
from .sqlite import SqliteTests, AsyncSqliteTests
