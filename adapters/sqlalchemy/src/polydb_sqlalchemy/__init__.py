"""
PolyDB SQLAlchemy Dialect

Entry point for SQLAlchemy dialect registration.
"""
from .dialect import PolydbDialect

__version__ = "0.1.0"
__all__ = ["PolydbDialect"]