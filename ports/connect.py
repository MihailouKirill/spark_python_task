from abc import ABC, abstractmethod

from pyspark.sql import SparkSession


class ConnectionPort(ABC):
    """
    Port for providing an active PySpark SparkSession
    """
    @abstractmethod
    def __call__(self)->SparkSession:
        """Create or return an active SparkSession instance.

        :return: Configured PySpark SparkSession.
        """
