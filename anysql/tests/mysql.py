"""
MySQL Backend UnitTests for AnySQL
"""
from typing import ClassVar
from unittest import skipIf

from ._base import DbTests, AsyncDbTests, db_closed
from .. import AsyncDatabase, Database

#** Variables **#
__all__ = ['MysqlTests', 'AsyncMysqlTests']

#** Classes **#

@skipIf(db_closed(3306), 'mysql test database not available')
class MysqlTests(DbTests):
    """
    """
    address = 'mysql://test-user:test-password@localhost:3306/test'

@skipIf(db_closed(3306), 'mysql test database not available')
class AsyncMysqlTests(AsyncDbTests):
    """
    """
    address = 'mysql://test-user:test-password@localhost:3306/test'
