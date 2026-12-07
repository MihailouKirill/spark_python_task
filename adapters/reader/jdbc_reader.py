from pyspark.sql import DataFrame, SparkSession

from config import Settings
from ports import ReaderPort


class ReadTable(ReaderPort):
    """
    Reads database tables into PySpark DataFrames via JDBC
    """
    def __init__(self,spark_ses : SparkSession, settings : Settings | None = None)->None:
        """

        Initialize JDBC reader with a SparkSession and connection settings

        :param spark_ses: Active PySpark session
        :param settings: Database connection settings;
        """
        self.spark_ses = spark_ses
        self.settings = settings or Settings()


    def __call__(self,table_name:str )->DataFrame:
        """
        Load a database table by name into a DataFrame

        :param table_name: Target table name
        :return:  Loaded PySpark DataFrame
        """
        df = (self.spark_ses.read.format("jdbc")
              .option("url",self.settings.db_url)
              .option("dbtable",table_name)
              .option("user",self.settings.db_user)
              .option("password",self.settings.db_password)
              .option("driver",self.settings.db_driver)
              .load())
        return df

