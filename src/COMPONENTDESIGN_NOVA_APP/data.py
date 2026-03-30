from loguru import logger
from typing import Literal
import pyspark
from pyspark.sql import SparkSession


class DeltaTableUtils:
    """Class to read/write data in the Unity Catalog of databricks

    Attributes
    ----------
    spark : SparkSession
        Session of current spark session
    catalog_name : str
        Catalog name, should the business_domain with then environment (_lab, _stage)
    schema_name : str
        Schecma name, should be the name of the project
    role : str
        The role which is the owner of the data. Used for writing operations

    Methods
    -------
    read_table(table_name: str) -> pyspark.sql.DataFrame
        Read a Delta table from the Unity Catalog
    write_table(df: pyspark.sql.DataFrame, table_name: str, save_mode: str = "overwrite") -> None
        Write a Delta table in the Unity Catalog

    Example
    -------
    >>> my_project.data import DeltaTableUtils
    ...
    >>> delta_table_utils = DeltaTableUtils(
    ...     spark,
    ...     catalog_name,
    ...     schema_name,
    ...     role
    ... )
    >>> df = delta_table_utils.read_table("my_table_stored_in_databricks")
    """

    def __init__(
        self,
        spark: SparkSession,
        catalog_name: str,
        schema_name: str,
        role: str
    ):
        """Setup all the necessary parameters to read/write/drop data in the Unity Catalog

        Parameters
        ----------
        spark : SparkSession
            Spark session object. Can be 'spark' if used in a notebook.
            Or self.spark in a Task.
        catalog_name : str
            Catalog name, should the business_domain with then environment (_lab, _stage)
        schema_name : str
            Schecma name, should be the name of the project
        role : str
            The role which is the owner of the data. Used for writing operations.
            If you don't know what to put, put the email of the person who creates the table.
        """

        self.spark = spark
        self.catalog_name = catalog_name
        self.schema_name = schema_name
        self.role = role

    def read_table(
        self,
        table_name: str
    ) -> pyspark.sql.DataFrame:
        """Read a Delta table from the Unity Catalog

        Example
        -------
        >>> my_project.data import DeltaTableUtils
        ...
        >>> delta_table_utils = DeltaTableUtils(
        ...     spark,
        ...     catalog_name,
        ...     schema_name,
        ...     role
        ... )
        >>> df = delta_table_utils.read_table("my_table_stored_in_databricks")
        """

        catalog_schema_table_string = f"{self.catalog_name}.{self.schema_name}.{table_name}"

        logger.info(f"Reading table: {catalog_schema_table_string}")
        return self.spark.read.table(f"{catalog_schema_table_string}")

    def _create_schema_if_not_exists(self, catalog_schema_name: str):
        logger.info(f"Create Schema: {catalog_schema_name}")
        self.spark.sql(f"""
            CREATE SCHEMA IF NOT EXISTS {catalog_schema_name}
        """)

    def _create_table_if_not_exists(self, catalog_schema_table_name: str):
        logger.info(f"Create table: {catalog_schema_table_name}")
        self.spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {catalog_schema_table_name}
        """)

    def _alter_schema_owner(self, catalog_schema_name: str, principal: str):
        logger.info(f"Set Owner '{principal}' to the schema: {catalog_schema_name}")
        self.spark.sql(f"""
            ALTER SCHEMA {catalog_schema_name} SET OWNER TO `{principal}`
        """)

    def _alter_table_owner(self, catalog_schema_table_name: str, principal: str):
        logger.info(f"Set Owner '{principal}' to the table: {catalog_schema_table_name}")
        self.spark.sql(f"""
            ALTER TABLE {catalog_schema_table_name} SET OWNER TO `{principal}`
        """)

    @staticmethod
    def _add_default_write_options(options: dict, save_mode: str) -> dict:
        if save_mode == "overwrite":
            options["overwriteSchema"] = "true"
        if save_mode == "append":
            options["mergeSchema"] = "true"

        return options

    def write_table(
        self,
        df: pyspark.sql.DataFrame,
        table_name: str,
        save_mode: str = "overwrite",
        options: dict = {}
    ) -> None:
        """Write a table in the Unity Catalog. Take care of checking if the catalog and schema
        exist. If the schema does not exist, it will be created.

        Parameters
        ----------
        df : pyspark.sql.DataFrame
            The pyspark dataframe you want to write in the Unity Catalog
        table_name : str
            Table name of the unity catalog
        save_mode : str, optional
            saving mode mode, by default "overwrite"
        options: dict, optional
            Options to pass to the write operation, by default {}

        Example
        -------
        >>> my_project.data import DeltaTableUtils
        ...
        >>> delta_table_utils = DeltaTableUtils(
        ...     spark,
        ...     catalog_name,
        ...     schema_name,
        ...     role
        ... )
        ...
        >>> data = [("Alice", 34), ("Bob", 45), ("Cathy", 29)]
        ...
        >>> columns = ["Name", "Age"]
        ...
        >>> df = spark.createDataFrame(data, schema=columns)
        >>> df = delta_table_utils.write_table(df, "my_table_stored_in_databricks")
        """

        catalog_schema_string = f"{self.catalog_name}.{self.schema_name}"
        catalog_schema_table_string = f"{self.catalog_name}.{self.schema_name}.{table_name}"

        if self.catalog_name != "labcatalog":
            # Only Lakehouse admins have the right to create schemas in the labcatalog
            self._create_schema_if_not_exists(catalog_schema_string)
            self._alter_schema_owner(catalog_schema_string, principal=self.role)

        self._create_table_if_not_exists(catalog_schema_table_string)
        if self.catalog_name != "labcatalog":
            # Only the person who create the table has the right to set an owner
            # to a table in the labcatalog
            self._alter_table_owner(catalog_schema_table_string, principal=self.role)

        logger.info(f"Writing table: '{catalog_schema_table_string}' with mode '{save_mode}'")

        options = self._add_default_write_options(options, save_mode)

        (
            df
            .write
            .mode(save_mode)
            .options(**options)
            .format("delta")
            .saveAsTable(f"{catalog_schema_table_string}")
        )

    def drop_table(
        self,
        table_name: str
    ) -> None:
        """Drop a Delta table from the Unity Catalog

        Example
        -------
        >>> my_project.data import DeltaTableUtils
        ...
        >>> delta_table_utils = DeltaTableUtils(
        ...     spark,
        ...     catalog_name,
        ...     schema_name,
        ...     role
        ... )
        >>> df = delta_table_utils.drop_table("my_table_stored_in_databricks")
        """
        catalog_schema_table_string = f"{self.catalog_name}.{self.schema_name}.{table_name}"

        logger.info(f"Drop table: {catalog_schema_table_string}")
        self.spark.sql(f"""
            DROP TABLE IF EXISTS {catalog_schema_table_string}
        """)


class SnowflakeSparkConnector:
    """
    Class to read/write data in Snowflake.

    Attributes
    ----------
    Look at the __init__ method for the attributes

    Methods
    -------
    read_table(table_name: str) -> pyspark.sql.DataFrame
        Load Snowflake table in a dataframe
    read_table_from_query(query: str) -> pyspark.sql.DataFrame
        Load Snowflake SQL query output in a dataframe
    write_table(df: pyspark.sql.DataFrame, table_name: str, mode="overwrite") -> None
        Write dataframe in an Snowflake table

    Example
    -------
    >>> my_project.data import SnowflakeSparkConnector
    ...
    >>> snf_connector = SnowflakeSparkConnector(
    ...    spark,
    ...    url,
    ...    user,
    ...    role,
    ...    database,
    ...    schema,
    ...    warehouse,
    ...    auth_method="password",
    ...    auth_key=password,
    ... )
    >>> df = snf_connector.read_table("my_table_stored_in_snowflake")
    """

    def __init__(
        self,
        spark: SparkSession,
        url: str,
        user: str,
        role: str,
        database: str,
        schema: str,
        warehouse: str,
        auth_method: Literal["password", "private_key"],
        auth_key: str,
        **kwargs
    ):
        """Initialize SnowflakeSparkConnector object.

        Two authentification methods are available: password and private_key.
        The right Spark option is used depending on the authentification method.

        It's mandatory to provide the authentification method and the corresponding key
        as parameters.

        All of the parameters define an "_option" dictionnary to send to the spark
        read/write operations.

        Parameters
        ----------
        spark : SparkSession
            Spark session object. Can be 'spark' if used in a notebook.
            Or self.spark in a Task.
        url : str
            Snowflake hostname
        user : str
            User name who runs the query
        role : str
            Snowflake role
        database : str
            Snowflake database
        schema : str
            Snowflake Schema
        warehouse : str
            Snowflake warehouse
        auth_method : Literal["password", "private_key"]
            Define the authentification method, can be either 'password' or 'private_key'.
        auth_key : str
            The authentification key, which is passed as the key of the spark option
        """

        sf_auth_key_option = self._get_auth_spark_option(auth_method)

        self._spark = spark
        self._options = {
            "sfUrl": url,
            "sfUser": user,
            "sfRole": role,
            "sfDatabase": database,
            "sfSchema": schema,
            "sfWarehouse": warehouse,
            sf_auth_key_option: auth_key,
            **kwargs
        }

    def _get_auth_spark_option(
        self,
        auth_method: Literal["password", "private_key"],
    ) -> str:
        """
        From the authentification method, return the corresponding
        spark option parameter name.
        """

        match auth_method:
            case "password":
                sf_auth_key_option = "sfPassword"
            case "private_key":
                sf_auth_key_option = "pem_private_key"
            case _:
                raise ValueError(f"""
                    'auth_method' parameter must be 'password'
                    or 'private_key' or you passed '{auth_method}'.
                """)

        return sf_auth_key_option

    def read_table(self, table_name: str) -> pyspark.sql.DataFrame:
        """Load Snowflake table in a dataframe.

        Parameters
        ----------
        table_name : str
            Table name.

        Example
        -------
        >>> my_project.data import SnowflakeSparkConnector
        ...
        >>> snf_connector = SnowflakeSparkConnector(
        ...    spark,
        ...    url,
        ...    user,
        ...    role,
        ...    database,
        ...    schema,
        ...    warehouse,
        ...    auth_method="password",
        ...    auth_key=password,
        ... )
        >>> df = snf_connector.read_table("my_table_stored_in_snowflake")

        Returns
        -------
        pyspark.sql.dataframe.DataFrame or pd.DataFrame
            Output of the SQL query.
        """
        return (
            self._spark.read
            .format("snowflake")
            .options(**self._options)
            .option("dbtable", table_name)
            .load()
        )

    def read_table_from_query(self, query: str) -> pyspark.sql.DataFrame:
        """Load Snowflake SQL query output in a dataframe.

        Parameters
        ----------
        query : str
            SQL query (note: multi-line triple-quoted strings work).

        Example
        -------
        >>> my_project.data import SnowflakeSparkConnector
        ...
        >>> snf_connector = SnowflakeSparkConnector(
        ...    spark,
        ...    url,
        ...    user,
        ...    role,
        ...    database,
        ...    schema,
        ...    warehouse,
        ...    auth_method="password",
        ...    auth_key=password,
        ... )
        >>> df = snf_connector.read_table_from_query("SELECT * FROM database.schema.my_table_stored_in_snowflake")

        Returns
        -------
        pyspark.sql.dataframe.DataFrame or pd.DataFrame
            Output of the SQL query.
        """
        return (
            self._spark.read
            .format("snowflake")
            .options(**self._options)
            .option("query", query)
            .load()
        )

    def write_table(
        self,
        df: pyspark.sql.DataFrame,
        table_name: str,
        mode="overwrite"
    ) -> None:
        """Write dataframe in an Snowflake table.

        Parameters
        ----------
        df : pyspark.sql.DataFrame
            Dataframe to write.
        table_name : str
            Snowflake table name.
        mode : str
            How to behave if the table already exists: 'append', 'truncate', 'overwrite', 'error'.

        Example
        -------
        >>> my_project.data import SnowflakeSparkConnector
        ...
        >>> snf_connector = SnowflakeSparkConnector(
        ...    spark,
        ...    url,
        ...    user,
        ...    role,
        ...    database,
        ...    schema,
        ...    warehouse,
        ...    auth_method="password",
        ...    auth_key=password,
        ... )
        ...
        >>> data = [("Alice", 34), ("Bob", 45), ("Cathy", 29)]
        >>> columns = ["Name", "Age"]
        >>> df = spark.createDataFrame(data, schema=columns)
        ...
        >>> df = snf_connector.write_table(df, "my_table_stored_in_snowflake")
        """
        (
            df.write
            .format("snowflake")
            .options(**self._options)
            .option("dbtable", table_name)
            .mode(mode)
            .save()
        )