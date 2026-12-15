"""
Sqlite Core and Backend UnitTests for AnySQL
"""
from typing import ClassVar

from ._base import DbTests, AsyncDbTests
from .. import AsyncDatabase, Database

#** Variables **#
__all__ = ['SqliteTests', 'AsyncSqliteTests']

#** Classes **#

class SqliteTests(DbTests):
    """
    """
    address  = 'sqlite://:memory:'
    datetime = False

class AsyncSqliteTests(AsyncDbTests):
    """
    """
    address  = 'sqlite://:memory:'
    datetime = False
