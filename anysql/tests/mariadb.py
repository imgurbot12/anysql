"""
MariaDB Backend UnitTests for AnySQL
"""
from typing import ClassVar
from unittest import skipIf

from ._base import DbTests, AsyncDbTests, db_closed
from .. import AsyncDatabase, Database

#** Variables **#
__all__ = ['MariaTests', 'AsyncMariaTests']

#** Classes **#

@skipIf(db_closed(3306), 'mariadb test database not available')
class MariaTests(DbTests):
    """
    """
    address = 'mariadb://test-user:test-password@localhost:3306/test'

@skipIf(db_closed(3306), 'mariadb test database not available')
class AsyncMariaTests(AsyncDbTests):
    """
    """
    address = 'mariadb://test-user:test-password@localhost:3306/test'
