"""
PolyDB SQLAlchemy Base Module

Common utilities and base classes.
"""
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker, declarative_base
from sqlalchemy.pool import NullPool


def create_polydb_engine(dsn: str, **kwargs):
    """
    Create a SQLAlchemy engine for PolyDB.
    
    Args:
        dsn: Connection string in format:
             polydb://user:pass@host:port/dbname?ssl=require
        **kwargs: Additional arguments passed to create_engine
    
    Returns:
        SQLAlchemy Engine instance
    """
    # Default pool settings for PolyDB
    defaults = {
        "poolclass": NullPool,  # Use NullPool for serverless/development
        "echo": False,
        "future": True,
    }
    defaults.update(kwargs)
    
    return create_engine(dsn, **defaults)


def create_polydb_session_factory(engine, **kwargs):
    """Create a session factory bound to the engine."""
    defaults = {
        "expire_on_commit": False,
        "autoflush": True,
    }
    defaults.update(kwargs)
    return sessionmaker(bind=engine, **defaults)


# Declarative base for models
Base = declarative_base()


__all__ = [
    "create_polydb_engine",
    "create_polydb_session_factory", 
    "Base",
]