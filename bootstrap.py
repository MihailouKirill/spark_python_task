from adapters.database import SparkSessionFactory
from adapters.reader import ReadTable
from adapters.writer import ConsoleWriter
from config import Settings
from pipeline import run_analytics


def bootstrap(
        name:str = 'pagila_analytics',
        shuffle_partitions:int =16
)->None:
    """
    collects dependencies into one pipeline and sets up runtime values

    :param name: spark application name
    :param shuffle_partitions:value for spark.sql.shuffle.partitions
    """
    settings = Settings()
    writer = ConsoleWriter(num_of_rows=1000,trunc = False)

    with SparkSessionFactory(name=name) as spark:
        spark.conf.set("spark.sql.shuffle.partitions",str(shuffle_partitions))
        reader = ReadTable(spark_ses =spark,settings =settings)

        run_analytics(reader=reader,writer=writer)
