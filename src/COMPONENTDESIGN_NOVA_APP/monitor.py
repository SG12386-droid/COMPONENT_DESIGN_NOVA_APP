import json
import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Literal, Optional, Union

from databricks.sdk import WorkspaceClient
from databricks.sdk.service import workspace
from databricks.sdk.service.catalog import (
    MonitorInferenceLog,
    MonitorInferenceLogProblemType,
    MonitorInfo,
    MonitorInfoStatus,
    MonitorRefreshListResponse,
    MonitorSnapshot,
    MonitorTimeSeries,
    QualityMonitorsAPI,
    MonitorRefreshInfoState
)
from loguru import logger

@dataclass
class DatabricksLakehouseMonitor:
    databricks_client: WorkspaceClient
    catalog: str
    schema: str
    monitoring_table: str
    baseline_table: Optional[str] = None
    giskard_table: Optional[str] = None
    wait_refresh: Optional[str] = False

    """This class helps the user to use the Databricks Lakehouse Monitoring
    python SDK. For further details, look at this doc :
    https://databricks-sdk-py.readthedocs.io/en/latest/workspace/catalog/quality_monitors.html

    To instantiate the class, you need to provide the following parameters:

    catalog: Databricks catalog. Basically, <business-domain>_<env>
    schema: Databricks schema. Basically, name of your project
    monitoring_table: Name of the table that will be used to store the monitoring data
    baseline_table: Optional. It's used for computing drift metrics.
        It would be a "ground truth" table, in terms of statistics (average, std, quartiles, distributions),
        or data quality (null values, unique values, etc)

    Attributes
    ----------
    Look at the __inint__ method for further details

    Methods
    -------
    create_or_update : None
        Create or update a monitor from the Databricks Lakehouse Monitoring SDK
    run_refresh : None
        Refresh the dashboard only if the monitor is active and if no refresh is running

    Example
    -------
    >>> from databricks.sdk import WorkspaceClient
    ...
    >>> from my_project.monitor import DatabricksLakehouseMonitor
    ...
    >>> databricks_client = WorkspaceClient()
    ...
    >>> monitor = DatabricksLakehouseMonitor(
    ...     databricks_client=databricks_client,
    ...     catalog="sal_lab",
    ...     schema="my_project",
    ...     monitoring_table="refined_monitoring_history",
    ...     baseline_table="refined_monitoring_baseline",
    ... )
    ...
    >>> profile_config ={
    ...     "timestamp_col": "timestamp_col",
    ...     "granularities": "1 year"],
    ...     "model_id_col": "model_id_col",
    ...     "prediction_col": "y_preds",
    ...     "problem_type": "classification",
    ...     "label_col": "target"
    ... }
    ...
    >>> monitor.create_or_update(
    ...    profile_type="classification",
    ...    profile_type_config=profile_config,
    ... )
    ...
    >>> monitor.run_refresh()
    """

    def __post_init__(self):
        # Build tables string
        self._monitoring_table = f"{self.catalog}.{self.schema}.{self.monitoring_table}"
        self._output_schema_name = f"{self.catalog}.{self.schema}"

        if self.baseline_table is not None:
            self._baseline_table = f"{self.catalog}.{self.schema}.{self.baseline_table}"

    @property
    def quality_monitors(self) -> QualityMonitorsAPI:
        return self.databricks_client.quality_monitors

    @property
    def info(self) :
        self.monitor = self.quality_monitors.get(
            table_name=self._monitoring_table
        )
        return self.monitor

    @property
    def list_refreshes(self) -> MonitorRefreshListResponse:
        return self.databricks_client.quality_monitors.list_refreshes(
            table_name=self._monitoring_table
        )

    @staticmethod
    def _monitor_inference_log_problem_type_factory(
        problem_type: str
    ) -> MonitorInferenceLogProblemType:
        if problem_type not in ["classification", "regression"]:
            raise AttributeError("""
                The problem_type needs to be one of the following : classification, regression
            """)
        else:
            problem_type_mapping = {
                "classification": MonitorInferenceLogProblemType.PROBLEM_TYPE_CLASSIFICATION,
                "regression": MonitorInferenceLogProblemType.PROBLEM_TYPE_REGRESSION
            }

            return problem_type_mapping[problem_type]

    def _profile_type_factory(
        self,
        profile_type: Literal["MonitorInferenceLog", "MonitorTimeSeries", "MonitorSnapshot"],
        profile_type_config: Dict[str, Any],
    ) -> Optional[Union[MonitorInferenceLog, MonitorTimeSeries, MonitorSnapshot]]:
        """Create an instance of the profile type chosen by the user.
        It's not possible to use a different profile type than:

        - InferenceLog
        - TimeSeries
        - Snapshot

        Parameters
        ----------
        profile_type : Literal["MonitorInferenceLog", "MonitorTimeSeries", "MonitorSnapshot"]
            The profile type, look the possibily of each class in the SDK doc
        profile_type_config : Dict[str, str]
            The configuration necessary for each profile type, for example, for MonitorInferenceLog:
            the granularities, timestamp_col, model_id_col, prediction_col, problem_type, label_col.
        kwargs : Dict[str, str]
            kwargs for the instantiation of the profile type. Look at the SDK doc
            for further details
        """
        if profile_type not in ["MonitorInferenceLog", "MonitorTimeSeries", "MonitorSnapshot"]:
            raise AttributeError("""
            The profile_type needs to be one of the following : InferenceLog, TimeSeries, Snapshot
            """)
        else:
            profile_type_mapping = {
                "MonitorInferenceLog": MonitorInferenceLog,
                "MonitorTimeSeries": MonitorTimeSeries,
                "MonitorSnapshot": MonitorSnapshot
            }

            profile_type_class = profile_type_mapping[profile_type]

            # Take care of the argument problem_type for the InferenceLog profile type
            # It needs to be an instance of the MonitorInferenceLogProblemType class
            if profile_type=="MonitorInferenceLog":
                    problem_type_obj = self._monitor_inference_log_problem_type_factory(
                        profile_type_config["problem_type"]
                    )
                    profile_type_config["problem_type"] = problem_type_obj

            return profile_type_class(
                    **profile_type_config
                )

    def _get_profile_type_param_name_for_creating_monitor(
        self,
        profile_type: Literal["MonitorInferenceLog", "MonitorTimeSeries", "MonitorSnapshot"]
    ) -> Literal["inference_log", "time_series", "snapshot"]:
        """Get the arguments of the profile type instance.

        Parameters
        ----------
        profile_type : Literal["MonitorInferenceLog", "MonitorTimeSeries", "MonitorSnapshot"]
            The profile type, look the possibily of each class in the doc
        """
        if profile_type not in ["MonitorInferenceLog", "MonitorTimeSeries", "MonitorSnapshot"]:
            raise AttributeError("""
                The profile_type needs to be one of the following :
                InferenceLog, TimeSeries, Snapshot
            """)

        profile_type_param_name_mapping = {
            "MonitorInferenceLog": "inference_log",
            "MonitorTimeSeries": "time_series",
            "MonitorSnapshot": "snapshot"
        }
        return profile_type_param_name_mapping[profile_type]

    def _create_monitoring_dashboard(
        self,
        profile_type: Literal["MonitorInferenceLog", "MonitorTimeSeries", "MonitorSnapshot"],
        profile_type_config: Dict[str, str],
        asset_dir: os.PathLike,
        **kwargs
    ) -> str:
        """Create a monitor from the Databricks Lakehouse Monitoring SDK.

        The user needs to add the configuration and the profile type

        Parameters
        ----------
        profile_type : Literal["InferenceLog", "TimeSeries", "Snapshot"]
            The profile type, look the possibily of each class in the doc
        profile_type_config : Dict[str, str]
            In a dictionary, all config for the profile type. Look at the SDK doc for further details
        kwargs : Dict[str, str]
            kwargs for the creation of the monitor. Look at the SDK doc
            for further details
        """
        profile_type_inst = self._profile_type_factory(profile_type, profile_type_config)

        # Prepare the arguments for the create method
        base_args = {
            "table_name": self._monitoring_table,
            "assets_dir": asset_dir,
            "output_schema_name": self._output_schema_name
        }
        # Conditionally add baseline_table_name if it exists
        if self.baseline_table is not None:
            base_args["baseline_table_name"] = self._baseline_table


        profile_type_param_name = self._get_profile_type_param_name_for_creating_monitor(
            profile_type
        )

        if profile_type_inst is not None:
            logger.info(f"Creating the monitor of the table: {self._monitoring_table}")
            info = self.quality_monitors.create(
                **base_args,
                **{profile_type_param_name: profile_type_inst},
                **kwargs
            )
            return self._retrieve_dashboard_id(info)
    
    def _retrieve_dashboard_id(
        self, 
        info: MonitorInfo
    ) -> str:
        """Waits for the new monitoring to become active and retrieves the dashboard id

        AttributeError exception will be raised if monitoring status does not become active
        AttributeError exception will be raised if dashboard_id is empty

        Parameters
        ----------
        info : MonitorInfo
            An object containing info about the monitoring creation
        """
        logger.info("Waiting for monitoring to become active")

        # Wait for monitor to be created
        while info.status ==  MonitorInfoStatus.MONITOR_STATUS_PENDING:
            info = self.quality_monitors.get(table_name=self._monitoring_table)
            time.sleep(10)

        # Check status of monitor creation and dashboard_id content
        if info.status == MonitorInfoStatus.MONITOR_STATUS_ACTIVE:
            if not info.dashboard_id:
                raise AttributeError("Monitoring creation failed, info.dashboard_id can't be null")
            # Everything ok, return dashboard_id
            return info.dashboard_id
        else:
            raise AttributeError("Monitoring creation failed, info.status should be MONITOR_STATUS_ACTIVE")   
        
    def _update_monitoring_dashboard(
        self,
        profile_type: Literal["MonitorInferenceLog", "MonitorTimeSeries", "MonitorSnapshot"],
        profile_type_config: Dict[str, str],
        **kwargs: Dict[str, str]
    ) -> None:
        """Update a monitor from the Databricks Lakehouse Monitoring SDK.

        The user needs to add the configuration and the profile type. Everytime
        the user make an update, databricks will release a new version of the dashboard.

        Parameters
        ----------
         profile_type : Literal["InferenceLog", "TimeSeries", "Snapshot"]
            The profile type, look the possibily of each class in the doc
        profile_type_config : Dict[str, str]
            In a dictionary, all config for the profile type. Look at the SDK doc for further details
        kwargs : Dict[str, str]
            kwargs of the updated parameters of the monitor.
            Look at the SDK doc for further details
        """
        # Prepare the arguments for the update method
        base_args = {
            "table_name": self._monitoring_table,
            "output_schema_name": self._output_schema_name
        }
        # Conditionally add baseline_table_name if it exists
        if self.baseline_table is not None:
            base_args["baseline_table_name"] = self._baseline_table
            
        profile_type_inst = self._profile_type_factory(profile_type, profile_type_config)
        profile_type_param_name = self._get_profile_type_param_name_for_creating_monitor(
            profile_type
        )

        logger.info(f"Updating the monitor of the table: {self._monitoring_table}")

        self.quality_monitors.update(
            **base_args,
            **{profile_type_param_name: profile_type_inst},
            **kwargs
        )

    def _download_lakeview_cfg_from_json(
        self,
        lakeview_json_cfg_filepath: os.PathLike
    ) -> bytes:
        """
        We use this function to load the standard json file of the dashboard
        provided with the stellai template. It will replace the configuration of
        default dashboard.

        Args:
            lakeview_json_cfg_filepath (os.PathLike): path to json file (in Databricks!)

        Raises:
            FileNotFoundError: json file not found

        Returns:
            bytes: content of the json file
        """
        if not Path(lakeview_json_cfg_filepath).exists():
            raise FileNotFoundError(f"The file {lakeview_json_cfg_filepath} doesn't exist")
        else:
            logger.info(f"Loading the json file from: {lakeview_json_cfg_filepath}")
            with self.databricks_client.workspace.download(str(lakeview_json_cfg_filepath)) as f:
                content = f.read()

            return content


    def _replace_lakeview_dashboard_with_json(
        self,
        dashboard_id, 
        dashboard_name: str,
        lakeview_json_cfg_filepath: os.PathLike,
    ) -> None:
        """
        Replace lakeview dashboard of table with the template one and replace the default
        query values to the current catalog, schema and table. Basically, here are
        the following steps:

        - Load the json file from the databricks Workspace as a dictionary
        - Update the value of the conf with the catalog/schema/monitoring table
            of the project
        - Replace the lakeview dashboard with the json conf
        """
        logger.info("Downloading and opening json file of dashboard")
        # Download the json File
        lakeview_dashboard_cfg = json.loads(
            self._download_lakeview_cfg_from_json(lakeview_json_cfg_filepath).decode('utf-8')
        )
        logger.info("Replacing default values in json")
        # Dictionary to map default dashboard keywords with our values (that may depend on target)
        mapping_dictionary = {
            "catalog": self.catalog,
            "schema": self.schema,
            "table": self.monitoring_table,
        }
        if self.giskard_table is not None:
            mapping_dictionary["giskard_table"] = self.giskard_table
            
        # Replace default values in json configuration
        # Enumerate the lists ['datasets'] of file_content
        for dataset in lakeview_dashboard_cfg['datasets']:
            # Enumerate the ['parameters'] for each dataset
            for parameter in dataset.get('parameters', []):
                keyword = parameter.get('keyword')
                for key, value in mapping_dictionary.items():
                    if keyword == key:
                        parameter.get('defaultSelection', {}).get('values', {}).get('values', [])[0]['value'] = value
                        
        # Convert the dashboard data to a JSON-formatted string
        serialized_dashboard = json.dumps(lakeview_dashboard_cfg)
        # If necessary, escape the quotes
        serialized_dashboard = serialized_dashboard.replace('"', '\"')
        logger.info("Replacing default dashboard")
        dashboard = self.databricks_client.lakeview.get(dashboard_id)
        dashboard.display_name = dashboard_name
        dashboard.serialized_dashboard = serialized_dashboard
        # Update the dashboard
        self.databricks_client.lakeview.update(
            dashboard_id=dashboard_id,
            dashboard=dashboard
        )




    def create_or_update(
        self,
        profile_type: Literal[
            "MonitorInferenceLog",
            "MonitorTimeSeries",
            "MonitorSnapshot"
        ],
        profile_type_config: Dict[str, str],
        dashboard_artifact_folder_path: os.PathLike,
        dashboard_name: Optional[str],
        lakeview_json_cfg_filepath: Optional[os.PathLike],
        **kwargs
    ) -> None:
        """Create or update a monitor from the Databricks Lakehouse Monitoring SDK
        depending on whether the quality monitor of the self._table_name exists or not.

        Parameters
        ----------
         profile_type : Literal["MonitorInferenceLog", "MonitorTimeSeries", "MonitorSnapshot"]
            The profile type, look the possibily of each class in the doc
        profile_type_config : Dict[str, str]
            The configuration necessary for each profile type, for example, for MonitorInferenceLog specify:
            the granularities, timestamp_col, model_id_col, prediction_col, problem_type, label_col.
        dashboard_artifact_folder_path: os.PathLike,
            The path of the dashboard artifact folder. If the dashboard is related to deployed workflow,
            you can put it inside your bundle/artifiact folder
        dashboard_name: Optional[str]
            Name of the new dashboard that you want to create
        lakeview_json_cfg_filepath: Optional[os.PathLike]
            Used when the monitor has to be created. This json file replaces
            some default values when Databricks creates the dashboard on its own
        kwargs : Dict[str, str]
            kwargs for the creation/update of the monitor.
            Look at the doc for further details

        Examples
        --------
        >>> from databricks.sdk import WorkspaceClient
        ...
        >>> from my_project.monitor import DatabricksLakehouseMonitor
        ...
        >>> databricks_client = WorkspaceClient()
        ...
        >>> monitor = DatabricksLakehouseMonitor(
        ...     databricks_client=databricks_client,
        ...     catalog="sal_lab",
        ...     schema="propensity-scoring-model",
        ...     monitoring_table="refined_monitoring_history",
        ...     monitoring_table="refined_monitoring_baseline",
        ... )
        ...
        >>> profile_type = "MonitorInferenceLog"
        >>> profile_type_config = {
        ...     "timestamp_col": "timestamp",
        ...     "granularities": ["1 year"],
        ...     "model_id_col": "model_id",
        ...     "prediction_col": "prediction",
        ...     "problem_type": "classification",
        ...     "label_col": "label"
        ... }
        ...
        >>> monitor.create_or_update(
        ...    profile_type=profile_type,
        ...    profile_type_config=profile_type_config,
        ...    dashboard_path=self.conf["dash-path"],
        ...    **kwargs_params
        ... )
        """
        try:
            logger.info("Creating or updating the monitoring dashboard")
            # We try to trigger an update getting the monitor for the table and update it
            # If monitor does not exist this will trigget the excpetion
            # In the exception catch we will create the dashboard!
            monitor = self.quality_monitors.get(table_name=self._monitoring_table)
            self._update_monitoring_dashboard(profile_type, profile_type_config, **kwargs)

        except Exception as exception:
            # The dashboard doesn't exist
            if exception.__class__.__name__ == "ResourceDoesNotExist" or exception.__class__.__name__ == "NotFound":
                logger.info("Dashboard creation")
                # When we create the dashboard, we receive the dashboard id
                dashboard_id = self._create_monitoring_dashboard(
                    profile_type,
                    profile_type_config,
                    dashboard_artifact_folder_path,
                    **kwargs
                )

                if (dashboard_name is None) or (lakeview_json_cfg_filepath is None):
                    raise AttributeError("""
                        The dashboard_name and the lakeview_json_cfg_filepath arguments are mandatory
                    """)
                else:
                    # Replace default dashboard with the one of the template
                    self._replace_lakeview_dashboard_with_json(
                        dashboard_id,
                        dashboard_name,
                        lakeview_json_cfg_filepath,
                    )
                if self.wait_refresh:
                    self._wait_refresh()
                    

    def _wait_refresh(self):
        refreshes = self.quality_monitors.list_refreshes(
            table_name=self._monitoring_table
        ).refreshes
        if not len(refreshes) > 0:
            raise ValueError("""
                At least one quality monitor refresh expected!
            """)
        logger.info("Refresh found, waiting for it to complete: this could take up to 10-20 mins")
        run_info = refreshes[0]
        while run_info.state in (MonitorRefreshInfoState.PENDING, MonitorRefreshInfoState.RUNNING):
            run_info = self.quality_monitors.get_refresh(
                table_name=self._monitoring_table, 
                refresh_id=run_info.refresh_id
            )
            time.sleep(20)
        if not run_info.state == MonitorRefreshInfoState.SUCCESS:
            raise ValueError("""
                Refresh did not succeed!
            """)
        logger.info("Refresh completed")

    def _check_if_any_state_is_running(self) -> bool:
        list_refreshes = self.quality_monitors.list_refreshes(
            table_name=self._monitoring_table
        ).refreshes

        # The list can be empty
        if list_refreshes is None:
            return False
        else:
            list_states = [
                refresh.state.value == "RUNNING"
                for refresh in list_refreshes
            ]
            return any(list_states)

    def run_refresh(self) -> None:
        """Refresh the dashboard only if the monitor is active and
        if no refresh is running

        Examples
        --------
        >>> from databricks.sdk import WorkspaceClient
        ...
        >>> from my_project.monitor import DatabricksLakehouseMonitor
        ...
        >>> databricks_client = WorkspaceClient()
        ...
        >>> monitor = DatabricksLakehouseMonitor(
        ...     databricks_client=databricks_client,
        ...     catalog="sal_lab",
        ...     schema="propensity-scoring-model",
        ...     monitoring_table="refined_monitoring_history",
        ...     monitoring_table="refined_monitoring_baseline",
        ... )
        ...
        >>> monitor.run_refresh()
        """
        #test without legacy dashboard
        if (self.info.status.value == "MONITOR_STATUS_ACTIVE" and
            not self._check_if_any_state_is_running()):

            self.quality_monitors.run_refresh(table_name=self._monitoring_table)
            logger.info("Refresh launched")
            if self.wait_refresh:
                self._wait_refresh()

        else:
            logger.info("""
                Refresh not launched because the monitor is not ACTIVE
                or a refresh is already running
            """)