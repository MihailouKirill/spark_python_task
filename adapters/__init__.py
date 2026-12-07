"""Infrastructure adapters implementing domain ports."""

from .database import SparkSessionFactory
from .reader import ReadTable
from .writer import ConsoleWriter

__all__: list[str] = [
    "ConsoleWriter",
    "ReadTable",
    "SparkSessionFactory",
]