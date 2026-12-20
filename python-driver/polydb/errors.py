"""DB-API 2.0 (PEP 249) exception hierarchy.

Standard exception tree:

    Warning
    Error
        InterfaceError
        DatabaseError
            DataError
            OperationalError
            IntegrityError
            InternalError
            ProgrammingError
            NotSupportedError
"""


class Warning(Exception):
    """Non-critical warning (data truncation, etc.)."""


class Error(Exception):
    """Base class for all driver errors."""


class InterfaceError(Error):
    """Errors related to the driver interface rather than the database."""


class DatabaseError(Error):
    """Errors related to the database."""


class DataError(DatabaseError):
    """Problems with the processed data (e.g. out of range, conversion)."""


class OperationalError(DatabaseError):
    """Errors outside the driver's control (connection lost, etc.)."""


class IntegrityError(DatabaseError):
    """Integrity constraint violation."""


class InternalError(DatabaseError):
    """Internal driver error."""


class ProgrammingError(DatabaseError):
    """Programming error (bad SQL, wrong table, etc.)."""


class NotSupportedError(DatabaseError):
    """Unsupported feature (driver or database cannot support it)."""


__all__ = [
    "Warning",
    "Error",
    "InterfaceError",
    "DatabaseError",
    "DataError",
    "OperationalError",
    "IntegrityError",
    "InternalError",
    "ProgrammingError",
    "NotSupportedError",
]
