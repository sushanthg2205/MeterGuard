class MeterGuardException(Exception):
    """Base exception for MeterGuard."""


class ConfigurationError(MeterGuardException):
    """Raised when project configuration is invalid."""


class EventValidationError(MeterGuardException):
    """Raised when an API usage event is invalid."""


class DuplicateEventError(MeterGuardException):
    """Raised when a duplicate event is detected."""


class BillingCalculationError(MeterGuardException):
    """Raised when billing calculation fails."""


class BillingIntegrityError(MeterGuardException):
    """Raised when billing integrity validation fails."""


class DataProcessingError(MeterGuardException):
    """Raised when data processing fails."""


class StorageError(MeterGuardException):
    """Raised when a storage operation fails."""
