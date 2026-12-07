from pathlib import Path
from types import TracebackType

from pyspark.sql import SparkSession

from ports import ConnectionPort


class SparkSessionFactory(ConnectionPort):
    """
    Creates and manages a PySpark SparkSession with JDBC driver classpath
    """
    def __init__(self, name:str,
                 jar_path:Path | None = None,
                 master: str | None = "local[*]",
                 ) -> None:
        """
        Initialize Spark session configuration.

        :param name: Spark application name
        :param jar_path: Path to JDBC driver JAR
        :param master: Spark master URL
        """
        self.name = name
        self.jar_path = jar_path or (Path(__file__).parents[2] / "config" / "jars" / "postgresql-42.7.4.jar")
        self.master = master
        # _spark - link which helps to close session
        self._spark :SparkSession | None = None

    def __call__(self)->SparkSession:
        """
        Creates or retrieves an active SparkSession and set log level to ERROR
        """
        spark = (SparkSession.builder.appName(f"{self.name}")
                 .master(self.master)
                 .config("spark.driver.extraClassPath", str(self.jar_path))
                 .getOrCreate())

        spark.sparkContext.setLogLevel("ERROR")
        self._spark = spark
        return spark
    def __enter__(self)->SparkSession:
        """Enter context manager and return an active SparkSession."""
        return self()

    def __exit__(self,
                 exc_type:type[BaseException] | None,
                 exc_value:BaseException | None,
                 exc_tb :TracebackType | None,
                 )->None:
        """Stop the managed SparkSession on context exit."""
        if self._spark is not None:
            self._spark.stop()
            self._spark = None









