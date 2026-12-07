from pyspark.sql import DataFrame

from ports import WriterPort


class ConsoleWriter(WriterPort):
    """
    Writes a PySpark DataFrame to the console.
    """
    def __init__(self,num_of_rows:int =1000, trunc:bool =False)->None:
        """
        configure  console table display options

        :param num_of_rows:max number of rows to display
        :param trunc: whether to truncate long column values
        """
        self.num_of_rows = num_of_rows
        self.trunc = trunc

    def write_into_console(self,df:DataFrame)->None:
        """
        Prints a DataFrame to the console

        :param df:dataframe to print
        :return:None
        """
        df.show(n = self.num_of_rows, truncate = self.trunc)