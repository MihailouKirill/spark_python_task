from abc import ABC, abstractmethod

from pyspark.sql import DataFrame


class WriterPort(ABC):
    """
    Interface for writing analytical PySpark DataFrames to an output target.
    """
    @abstractmethod
    def write_into_console(self,df:DataFrame )->None:
        """
        write a dataframe to the configured output destination

        :param df:
        :return:
        """
