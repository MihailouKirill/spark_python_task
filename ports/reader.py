from abc import ABC, abstractmethod

from pyspark.sql import DataFrame


class ReaderPort(ABC):
    """
    Port for reading tabular datasets into a PySpark DataFrame
    """

    @abstractmethod
    def __call__(self,table_name:str )->DataFrame:
        """Load a table or dataset by name into a PySpark DataFrame

        :param table_name: Name of the table or source dataset to read
        :return: Loaded PySpark DataFrame
        """