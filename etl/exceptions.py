class DimensionReadError(ValueError):
    """Base error for location-dimension workbook structural problems."""


class DimensionTimeReadError(DimensionReadError):
    """Raised when the time-dimension workbook has an invalid structure."""


class DimensionUbicacionReadError(DimensionReadError):
    """Raised when a location-dimension workbook has an invalid structure."""
