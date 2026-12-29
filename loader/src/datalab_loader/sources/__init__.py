"""Data sources. A new kind of source (API, CSV...) implements `Source`."""

from datalab_loader.sources.base import ExtractWindow, Source

__all__ = ["ExtractWindow", "Source"]
