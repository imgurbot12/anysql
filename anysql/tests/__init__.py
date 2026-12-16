"""
Simple UnitTests for AnySQL
"""
from .. import AsyncDatabase, Database

#** Variables **#
__all__ = [
    'EscapeTests',
    'MysqlTests',
    'MariaTests',
    'AsyncMariaTests',
    'AsyncMysqlTests',
    'PostgresTests',
    'AsyncPostgresTests',
    'SqliteTests',
    'AsyncSqliteTests',
]

#** Imports **#
from .escape import EscapeTests
from .mariadb import MariaTests, AsyncMariaTests
from .mysql import MysqlTests, AsyncMysqlTests
from .postgres import PostgresTests, AsyncPostgresTests
from .sqlite import SqliteTests, AsyncSqliteTests
