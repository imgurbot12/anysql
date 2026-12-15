"""
Postgres Backend UnitTests for AnySQL
"""
from typing import ClassVar
from unittest import skipIf

from ._base import INIT, DbTests, AsyncDbTests, db_closed
from .. import AsyncDatabase, Database

#** Variables **#
__all__ = ['PostgresTests', 'AsyncPostgresTests']

PG_INIT = INIT.replace('DATETIME', 'TIMESTAMP')

#** Classes **#

@skipIf(db_closed(5432), 'postgres test database not available')
class PostgresTests(DbTests):
    """
    """
    address = 'postgres://test-user:test-password@localhost/test'
    init    = PG_INIT

@skipIf(db_closed(5432), 'postgres test database not available')
class AsyncPostgresTests(AsyncDbTests):
    """
    """
    address = 'postgres://test-user:test-password@localhost/test'
    init    = PG_INIT
