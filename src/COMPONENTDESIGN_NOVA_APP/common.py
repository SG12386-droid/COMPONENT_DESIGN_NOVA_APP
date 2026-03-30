from __future__ import annotations

import os
import pathlib
from abc import ABC, abstractmethod
from argparse import ArgumentParser
from typing import Any, Dict, List, Optional, Tuple, Union

import yaml
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.workspace import (
    SecretsAPI,
    AclPermission,
)
from loguru import logger
from pyspark.sql import SparkSession



def get_dbutils(
    spark: SparkSession,
) -> DBUtils :  # please note that this function is used in mocking by its name
    try:
        from pyspark.dbutils import DBUtils
        
        if "dbutils" not in locals():
            utils = DBUtils(spark)
            return utils
        else:
            return locals().get("dbutils")
    except ImportError:
        raise ImportError("No DBUtils found in the runtime")


def prepare_spark_session() -> SparkSession:
    """If the code is run in Databricks, it will return a new spark session
    built with pyspark.
    If not, it will return a new spark session built with databrcks-connect
    """
    try:
        from databricks.connect import DatabricksSession
        spark: SparkSession = DatabricksSession.builder.getOrCreate() #type: ignore
        return spark
    except ImportError:
        try:
            return SparkSession.builder.getOrCreate()
        except Exception:
            logger.error("No spark installation found")
            raise

class Task(ABC):
    """
    This is an abstract class that provides handy interfaces to implement
    workloads (e.g. jobs or job tasks).
    Create a child from this class and implement the abstract launch method.
    Class provides access to the following useful objects:
    * self.spark is a SparkSession
    * self.dbutils provides access to the DBUtils
    * self.conf provides access to the parsed configuration of the job
    """

    def __init__(
        self,
        spark: Optional[SparkSession] = None,
        init_conf: Optional[Dict[str, Any]] = None,
        conf_file: Optional[Union[str, os.PathLike]] = None
    ):
        self.target = None
        if not spark:
            self.spark = prepare_spark_session()
        else:
            self.spark = spark

        self.dbutils = self.get_dbutils()

        self._databricks_client = DatabricksClient(
            spark=self.spark,
            dbutils=self.dbutils
        )

        if init_conf:
            self.conf = init_conf
        else:
            self.conf = self._provide_config(conf_file)

        self._log_conf()

    @property
    def databricks_client(self) -> DatabricksClient:
        return self._databricks_client

    @databricks_client.setter
    def databricks_client(self) -> None:
        raise AttributeError("""
            You cannot set the databricks workspace client after the Task has been initialized
        """)

    @property
    def databricks_workspace_client(self) -> WorkspaceClient:
        return self._databricks_client.client

    def get_dbutils(self):
        utils = get_dbutils(self.spark)

        if not utils:
            logger.warning("No DBUtils defined in the runtime")
        else:
            logger.info("DBUtils class initialized")

        return utils

    @staticmethod
    def _read_config(
        conf_file: Optional[Union[str, os.PathLike]]
    ) -> Dict[str, Any]:
        if conf_file:
            config = yaml.safe_load(pathlib.Path(conf_file).read_text())
            return config
        else:
            return {}

    @staticmethod
    def _extract_target_conf_from_project_conf(
        conf: Dict[str, Any],
        target: str
    ) -> Optional[Dict[str, Any]]:
        """The target conf should be the value of self.conf["targets"],
        dictionary in the form of :
        {
            "lab_personal": {
                "paramA": "value1",
                "paramB": "value2",
            }
            "lab_personal": {
                "paramA": "value12",
                "paramB": "value22",
            }
            ...
            # With other targets if you need to
        }

        If the target is "lab_personal", this function returns:

        {
            "paramA": "value1",
            "paramB": "value2",
        }

        """
        dict_target = conf["targets"]
        try:
            target_conf = dict_target[target]
            return target_conf
        except KeyError:
            logger.error(f"""
                No target conf found in the configuration for the target {target}
            """)

    def _manage_targets_project_conf(
        self,
        conf: Dict[str, Any]
    ) -> Dict[str, Any]:
        """If the target param has been provided in the script parameters,
        Look at the project conf if a "targets" key exists. If it does:
            - extract the dictionnary from it add all the keys to the conf dictionnary
            - delete the "targets" key from the conf dictionnary

        If the target param doesn't exist, do nothing.
        """

        if self.target is not None and "targets" in conf.keys():
            if self.target in conf["targets"].keys():
                target_conf = self._extract_target_conf_from_project_conf(conf, self.target)
                conf = {
                    **conf,
                    **target_conf
                }
            del conf["targets"]
        
        if self.target is not None:
            conf["target"] = self.target

        return conf

    def _build_conf_from_script_params(
        self,
        script_params: List[Tuple[str, Optional[str]]]
    ) -> Dict[str, Any]:
        """Build a configuration dictionary from the script parameters got
        in the script_params. If the script param is a path, it reads it
        as a yml file and build a dictionnary from it.

        If the "target" param is provided from the script parameters, it extracts
        the right target from the "targets" key in the project conf and adds it to
        the conf dictionnary. Look at the _manage_targets_project_conf() methods
        for further details.

        Parameters
        ----------
        script_params : List[Tuple[str, Optional[str]]]
            Should be in the form of :
            [
                (param1, value1),
                (param2, value2)
            ]

        Returns
        -------
        Optional[Dict[str, Any]]
            Configuration dictionnary in the form of :
            {
                param1: value1,
                param2: value2
            }
        """
        conf = {}
        for param_name, value in script_params:
            if value is not None:
                if param_name in ["global_conf_file", "task_conf_file"]:
                    conf = {
                        **conf,
                        **self._read_config(value)
                    }
                else:
                    if param_name == "target":
                        self.target = value
                    else:
                        conf[param_name] = value

        conf = self._manage_targets_project_conf(conf)

        return conf

    def _load_config_from_script_params(self) -> Dict[str, Any]:
        """Read all possible parameters in from script parameters.
        The conf is built using the _build_conf_from_script_params method.

        If a param is a path, the path is supposed to be a yaml file. So the
        conf of the yaml file is merged with the other conf/params.
        """

        p = ArgumentParser()
        p.add_argument("--global-conf-file", required=False, type=str)
        p.add_argument("--task-conf-file", required=False, type=str)
        p.add_argument("--target", required=False, type=str)
        p.add_argument("--catalog", required=False, type=str)
        p.add_argument("--schema", required=False, type=str)
        p.add_argument("--landingzone", required=False, type=str)
        p.add_argument("--role", required=False, type=str)
        p.add_argument("--secrets-scope-azure", required=False, type=str)
        p.add_argument("--secrets-scope-databricks", required=False, type=str)
        p.add_argument("--snfuser", required=False, type=str)
        p.add_argument("--snfscope", required=False, type=str)
        p.add_argument("--snfrole", required=False, type=str)
        p.add_argument("--snfwarehouse", required=False, type=str)
        p.add_argument("--snfdatabase", required=False, type=str)
        p.add_argument("--snfschema", required=False, type=str)
        p.add_argument("--mlflow-experiment-name", required=False, type=str)
        p.add_argument("--model-name", required=False, type=str)
        p.add_argument("--dash-path", required=False, type=str)
        p.add_argument("--dash-name", required=False, type=str)
        p.add_argument("--warehouse-id", required=False, type=str)
        p.add_argument("--permission-level-workflow", required=False, type=str)
        p.add_argument("--sql-files-path", required=False, type=str)
        p.add_argument("--bundle-name", required=False, type=str)
        p.add_argument("--business-domain", required=False, type=str)
        p.add_argument("--user-short-name", required=False, type=str)
        p.add_argument("--attached-files-folder", required=False, type=str)

        scipt_params: List[Tuple[str, Optional[str]]] = p.parse_known_args()[0]._get_kwargs()

        conf = self._build_conf_from_script_params(scipt_params)

        if conf is None:
            logger.warning("No configuration was provided in the script parameters")

        return conf

    def _provide_config(
        self,
        conf_file: Optional[Union[str, os.PathLike]] = None
    )-> Dict[str, Any]:
        if conf_file:
            logger.info(
                f"Conf file was provided, reading configuration from {conf_file}"
            )
            return self._read_config(conf_file)
        else:
            logger.info(
                "Reading configuration from script parametrs"
            )
            return self._load_config_from_script_params()

    def _log_conf(self):
        # log parameters
        logger.info("Launching job with configuration parameters:")
        for key, item in self.conf.items():
            logger.info(
                "\t Parameter: %-30s with value => %-30s" % (key, item))

    @abstractmethod
    def launch(self):
        """
        Main method of the job.
        :return:
        """
        pass


class DatabricksClient:
    """This class provides a wrapper around the WorkspaceClient from the databricks-cli package.
    It helps the user in the case of instantiate the client with a specific configuration.

    Attributes
    ----------
    client : databricks.sdk.WorkspaceClient
        The databricks workspace client
    spark : SparkSession
        The spark session
    dbutils : DBUtils
        Utils function from Databricks. Mainly used for the secrets

    Methods
    ----------
    set_uc_model_owner
        Set the owner of a model in the Unity Catalog
    set_uc_model_privileges
        Update the privileges of a model in the Unity Catalog
    secrets_create_scope
        Create a scope with a Databricks backend
    secrets_put_acl_on_scope
        Add/Put an ACL to a scope of a secret vault
    secrets_put_secret
        Put a new secrets inside a scope
    secrets_get_secret
        Get a secret from a scope

    Example
    -------
    >>> from my_project.common import DatabricksClient
    ...
    >>> databricks_client = DatabricksClient()
    ...
    >>> databricks_client.client.tables.exists("catalog.schema.table")

    For further details, please refer to the databricks-cli documentation

    - https://docs.databricks.com/en/dev-tools/sdk-python.html
    - https://databricks-sdk-py.readthedocs.io/en/latest/index.html
    """

    def __init__(
        self,
        spark: SparkSession,
        dbutils: Optional[DBUtils]=None,
        **kwargs
    ) -> None:

        self.dbutils = self._setup_dbutils(spark, dbutils)

        self._client = WorkspaceClient(**kwargs)

    def _setup_dbutils(
        self,
        spark: SparkSession,
        dbutils: Optional[DBUtils]
    ) -> DBUtils:
        if dbutils is None:
            return get_dbutils(spark)
        else:
            return dbutils

    @property
    def client(self) -> WorkspaceClient:
        return self._client

    @client.setter
    def client(self, new_client: WorkspaceClient):
        if not isinstance(new_client, WorkspaceClient):
            raise TypeError("""
                Workspace must be of type WorkspaceClient from databricks-cli package.
            """)
        self._client = new_client
    
    @property
    def _secrets(self) -> SecretsAPI:
        return self.client.secrets
    
    def set_uc_model_owner(self, model_name: str, owner: str) -> None:
        """Set the owner of a model in the Unity Catalog.

        Parameters
        ----------
        model_name : str
            Must be of the form "<catalog>.<schema>.<model_name>"
        owner : str
            Owner name, can be a group or a user name.

        Example
        -------
        >>> from my_project.common import DatabricksClient
        ...
        >>> client = DatabricksClient()
        ...
        >>> model_name = "catalog.my_project.my_model"
        ...
        >>> client.set_uc_model_owner(model_name, "ZSNF.ENGdtsana")
        """
        client = self.client

        client.registered_models.update(model_name, owner=owner)

    def set_uc_model_privileges(
        self,
        model_name: str,
        principal: str,
        permission_level: str
    ) -> None:
        """Update the privileges of a model in the Unity Catalog

        Parameters
        ----------
        model_name : str
            Must be of the form "<catalog>.<schema>.<model_name>"
        principal : str
            A group or a service principal of Databricks
        permission_level : str
            Because we change the permission level of a model, the only available
            privileges are: "ALL_PRIVILEGES", "APPLY_TAG", "EXECUTE". Look at the
            databricks-sdk documentation for further details.

        Example
        -------
        >>> from my_project.common import DatabricksClient
        ...
        >>> client = DatabricksClient()
        ...
        >>> model_name = "catalog.my_project.my_model"
        ...
        >>> client.set_uc_model_privileges(model_name, "ZSNF.ENGdtsana", "ALL_PRIVILEGES")
        """
        client = self.client

        import databricks.sdk.service.catalog as databricks_uc

        client.grants.update(
            securable_type=databricks_uc.SecurableType.FUNCTION,
            full_name=model_name,
            changes=[
                databricks_uc.PermissionsChange(
                    add=[databricks_uc.Privilege[permission_level]],
                    principal=principal
                )
            ]
        )

    def secrets_create_scope(self, scope: str, **kwargs) -> None:
        """Create a scope with a Databricks backend.

        If needed, you can provide more information about the scope
        with the kwargs parameters.

        You can find more information about the available parameters:
        https://databricks-sdk-py.readthedocs.io/en/latest/workspace/workspace/secrets.html

        Parameters
        ----------
        scope : str
            Name of the scope you want to create
        kwargs : dict
            Additional parameters to provide to the scope creation

        Example
        -------
        >>> from my_project.common import DatabricksClient
        ...
        >>> client = DatabricksClient()
        ...
        >>> scope = "my_scope_project_name"
        ...
        >>> client.secrets_create_scope(scope)
        """

        self._secrets.create_scope(scope, **kwargs)

    def secrets_put_acl_on_scope(
        self,
        scope: str,
        principal: str,
        permission: AclPermission
    ) -> None:
        """Add/Put an ACL to a scope of a secret vault.

        If needed, you can provide more information about the scope
        with the kwargs parameters.

        You can find more information about the available parameters:
        https://databricks-sdk-py.readthedocs.io/en/latest/workspace/workspace/secrets.html

        Parameters
        ----------
        scope : str
            The name of the scope to apply permissions to
        principal : str
            The principal in which the permission is applied.
        permission : AclPermission
            The permission level applied to the principal
        kwargs : dict
            Additional parameters to provide to the scope creation

        Example
        -------
        >>> from my_project.common import DatabricksClient
        >>> from databricks.sdk.service.workspace import AclPermission
        ...
        >>> client = DatabricksClient()
        ...
        >>> scope = "my_scope_project_name"
        ...
        >>> principal = "ZSNF.SALdtsana"
        ...
        >>> permission = AclPermission.MANAGE
        ...
        >>> client.secrets_put_acl(scope, principal, permission)
        """

        self._secrets.put_acl(scope, principal, permission)

    def secrets_put_secret(
        self,
        scope: str,
        key: str,
        value: str
    ) -> None:
        """Put a new secrets inside a scope. The scope has to exist. You can
        use the secrets_create_scope method to create a new scope.

        You can find more information about the available parameters:
        https://databricks-sdk-py.readthedocs.io/en/latest/workspace/workspace/secrets.html

        Parameters
        ----------
        scope : str
            Name of the scope you want to add the secret
        key : str
            Key name of the new secret
        value : dict
            Value of this new secret

        Example
        -------
        >>> from my_project.common import DatabricksClient
        ...
        >>> client = DatabricksClient()
        ...
        >>> scope = "my_scope_project_name"
        ...
        >>> key = "my_secret_key"
        ...
        >>> value = "password"
        ...
        >>> client.secrets_put_secret(scope, principal, permission)
        """

        self._secrets.put_secret(scope, key, string_value=value)

    def secrets_get_secret(
        self,
        scope: str,
        key: str
    ) -> str:
        """Get a secret from a scope. dbutils from DAtabricks is used to get the secret
        and not the python SDK because we can get the bytes representation of the secret
        the python SDK and the string itself

        You can find more information about the available parameters:
        https://databricks-sdk-py.readthedocs.io/en/latest/workspace/workspace/secrets.html

        Parameters
        ----------
        scope : str
            Name of the scope you want to get the secret
        key : str
            Key name of the secret you want to get

        Example
        -------
        >>> from my_project.common import DatabricksClient
        ...
        >>> client = DatabricksClient()
        ...
        >>> scope = "my_scope_project_name"
        ...
        >>> key = "my_secret_key"
        ...
        >>> client.get_secret(scope, key)
        """
        return self.dbutils.secrets.get(scope, key)