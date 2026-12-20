"""
PolyDB SQLAlchemy Execution Context

Custom execution context for result processing and sequence handling.
"""
from sqlalchemy.dialects.postgresql import PGExecutionContext
from sqlalchemy.engine import ResultProxy


class PolydbExecutionContext(PGExecutionContext):
    """
    Custom execution context for PolyDB.
    
    Handles:
    - Sequence/Identity value retrieval (RETURNING clause)
    - Result proxy customization
    - Lastrowid for auto-increment columns
    """
    
    def fire_sequence(self, seq, type_):
        """
        Execute a sequence and return the next value.
        
        For PolyDB, we use PostgreSQL-style sequences.
        """
        # For identity columns, we don't fire sequence explicitly
        # The value is returned via RETURNING clause
        if self.compiled and self.compiled._has_returning:
            return None
        return super().fire_sequence(seq, type_)
    
    def get_lastrowid(self):
        """
        Get the last inserted row ID.
        
        For PolyDB with RETURNING clause, this is populated
        from the returned result set.
        """
        if self.compiled and self.compiled._has_returning:
            # The returning result should have been processed
            # and stored in _lastrowid by post_exec
            return self._lastrowid
        return super().get_lastrowid()
    
    def post_exec(self):
        """
        Post-execution processing.
        
        Extract returned values from RETURNING clause for identity columns.
        """
        if self.compiled and self.compiled._has_returning:
            # Result proxy should contain the returned columns
            if self.result_proxy and self.result_proxy.returns_rows:
                row = self.result_proxy.fetchone()
                if row:
                    # Assume first column is the identity value
                    self._lastrowid = row[0]
        super().post_exec()
    
    def create_cursor(self):
        """Create a cursor with PolyDB-specific settings."""
        cursor = super().create_cursor()
        # Configure cursor for PolyDB if needed
        return cursor


__all__ = ["PolydbExecutionContext"]