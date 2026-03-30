from __future__ import annotations

import datetime
from abc import ABC, abstractmethod
from dataclasses import dataclass
import logging
from typing import Any, Callable, Dict, List, Optional

import giskard as gsk
import mlflow
import pandas as pd
from giskard.core.core import SupportedModelTypes
from giskard import Dataset, Model
from giskard.scanner.report import ScanReport
from loguru import logger
from mlflow.deployments import BaseDeploymentClient, get_deploy_client
from numpy.typing import ArrayLike

@dataclass
class MlFlowClientUnityCatalog:
    experiment_name: str

    """This class helps the user to manage his MlFlow configuration using the
    Unity Catalog as a registry.
    Once the user create an instance of this class,
    it will set the registry uri to "databricks-uc" and the experiment name to the
    provided name
    
    Attributes
    ----------
    experiment_name : str`
        Name of the experiment to use in the MlFlow tracking server

    Methods
    -------
    get_client : mlflow.MlflowClient
        Get the mlflow client to interact with the Databricks mlflow server
    get_deploy_client : mlflow.deployments.BaseDeploymentClient
        Get the deployment client to interact with the Databricks model serving
    build_endpoint_config : Dict
        Build the configuration to deploy a model in a Databricks model serving endpoint
    create_model_endpoint : Dict
        Create a model serving endpoint using the mlflow python SDK
    update_model_endpoint : Dict
        Update a existing model serving endpoint using the mlflow python SDK
    score_model_endpoint : Dict
        Score a model serving endpoint using the mlflow python SDK

    Example
    -------
    >>> from my_project.ml import MlFlowClientUnityCatalog
    ...
    >>> mlflow_client = MlFlowClientUnityCatalog("my_experiment")
    ...
    >>> mlflow.log_param("my_param", 42)
    ...
    >>> mlflow.register_model(model_uri, f"{catalog}.{schema}.{model_name}")
    """

    def __post_init__(self):
        mlflow.set_registry_uri("databricks-uc")
        if "/Workspace" in self.experiment_name:
            self.experiment_name = self.experiment_name.replace("/Workspace", "")
        mlflow.set_experiment(self.experiment_name)

    @staticmethod
    def get_client() -> mlflow.MlflowClient:
        return mlflow.MlflowClient()

    @staticmethod
    def get_deploy_client() -> BaseDeploymentClient:
        deploy_client = get_deploy_client("databricks")

        if deploy_client:
            return deploy_client
        else:
            raise Exception(
                "Could not get the Databricks deployment client from mlflow"
            )

    @staticmethod
    def build_endpoint_config(
        catalog: str,
        schema: str,
        model_name: str,
        registered_model_version: int,
        workfload_size: str = "Small"
    ) -> Dict:
        """Build the configuration to deploy a model in a Databricks model
        serving endpoint
        Find further details about the endpoint config here:
        https://docs.databricks.com/en/machine-learning/model-serving/create-manage-serving-endpoints.html
        Parameters
        ----------
        catalog : str
            Catalog in the Unity Catalog where the model you want to deploy is stored.
        schema : str
            Schema in the Unity Catalog where the model you want to deploy is stored.
        model_name : str
            Name of your model in the Unity Catalog
        registered_model_version : int
            Version of the model
        workfload_size : str, optional
            Size of the VM that supports the deployment, by default "Small"
        Returns
        -------
        Dict
            The endpoint configuration to use with mlflow
        """
        return {
            "served_entities": [
                {
                    "name": model_name,
                    "entity_name": f"{catalog}.{schema}.{model_name}",
                    "entity_version": registered_model_version,
                    "workload_size": workfload_size,
                    "scale_to_zero_enabled": "true"
                }
            ],
            "traffic_config": {
                "routes": [
                    {
                        "served_model_name": model_name,
                        "traffic_percentage": 100
                    }
                ]
            }
        }

    def create_model_endpoint(self, model_serving_endpoint_name: str, endpoint_config: Dict) -> Dict:
        """Create a model serving endpoint using the mlflow python SDK with
        the Databricks deployment client.
        Parameters
        ----------
        model_serving_endpoint_name : str
            Name of the model serving endpoint to create. E.g. "my-model-endpoint"
        endpoint_config : Dict
            Your own configuration of the model endpoint. You can use the
            build_endpoint_config method to create it.
        Returns
        -------
        Dict
            The configuration of the created model serving endpoint.
        Example
        -------
        >>> from my_project.ml import MlFlowClientUnityCatalog
        ...
        >>> mlflow_client = MlFlowClientUnityCatalog("my_experiment")
        ...
        >>> endpoint_config = mlflow_client.build_endpoint_config(
        ...    catalog="catalog_env",
        ...    schema="project_name",
        ...    model_name=model_name,
        ...    registered_model_version=1
        ... )
        ...
        >>> mlflow_client.create_model_endpoint(model_name, endpoint_config)
        """
        endpoint = self.get_deploy_client().create_endpoint(
            name=model_serving_endpoint_name,
            config=endpoint_config
        )
        return endpoint

    def update_model_endpoint(self, model_serving_endpoint_name: str, endpoint_config: Dict) -> Dict:
        """Update a existing model serving endpoint using the mlflow python SDK with
        the Databricks deployment client.
        Parameters
        ----------
        model_serving_endpoint_name : str
            Name of the model serving endpoint to create. E.g. "my-model-endpoint"
        endpoint_config : Dict
            Your own configuration of the model endpoint. You can use the
            build_endpoint_config method to create it.
        Returns
        -------
        Dict
            The updated configuration of the model serving endpoint.
        Example
        -------
        >>> from my_project.ml import MlFlowClientUnityCatalog
        ...
        >>> mlflow_client = MlFlowClientUnityCatalog("my_experiment")
        ...
        >>> endpoint_config = mlflow_client.build_endpoint_config(
        ...    catalog="catalog_env",
        ...    schema="project_name",
        ...    model_name=model_name,
        ...    registered_model_version=1
        ... )
        ...
        >>> mlflow_client.update_model_endpoint(model_name, endpoint_config)
        """
        endpoint = self.get_deploy_client().update_endpoint(
            endpoint=model_serving_endpoint_name,
            config=endpoint_config
        )
        return endpoint

    def score_model_endpoint(self, model_serving_endpoint_name: str, data: Dict):
        """Score a model serving endpoint using the mlflow python SDK with
        the Databricks deployment client.
        Parameters
        ----------
        model_serving_endpoint_name: str
            The name of the model serving endpoint to use.
        data: Dict
            The data to score.
        Returns
        -------
        Dict
            The predictions of the model
        Example
        -------
        >>> from my_project.ml import MlFlowClientUnityCatalog
        ...
        >>> mlflow_client = MlFlowClientUnityCatalog("my_experiment")
        ...
        >>> payload_json = {
        ...     "dataframe_records": [
        ...             {'feature1': 446.0,
        ...             'feature2': 0.0}
        ...     ]
        ... }
        ...
        >>> mlflow_client.score_model_endpoint(model_name, payload_json)
        """
        response = self.get_deploy_client().predict(
            endpoint= model_serving_endpoint_name,
            inputs = data
        )
        return response


class BaseGiskardEvaluator(ABC):
    """
    This is a base abstract class for the following classes:
    - GiskardEvaluatorClassifier
    - GiskardEvaluatorRegressor
    It contains the common methods and attributes of the Giskard Evaluators classes.
    Giskard allows Data Scientists to scan and assess their machine learning models
    in term of Robustness, Data Quality, Performance of sub-population and data drift.
    By now, only the scan is available in the base class not the testing features
    from the Giskard package
    Basically, a GiskardEvaluator makes the following things
    1. Wraps the dataset in a giskard object
    2. Wraps the model in a giskard object
    3. Run a scan on the model and the dataset
    4. Optional: Send the scan results to mlflow as artifacts
    If you want to use it for creating your own GiskardEvaluator you need to
    implement all the abstract methods:
    - _get_recommanded_scan_params()
    - _wrap_giskard_model()
    If you want to go further, you can see the doc here: https://docs.giskard.ai/en/stable/
    """
    def __init__(
        self,
        model_predict_fn: Callable[[pd.DataFrame], ArrayLike],
        dataset: pd.DataFrame,
        model_name: str,
        features: List[str],
        cat_columns: Optional[List[str]] = None,
        target: Optional[str] = None,
        verbose: Optional[bool] = False
    ):
        """Instantiate a BaseGiskardEvaluator from the main components and wrap
        the dataset and the function used to make predictions.
        Parameters
        ----------
        model_predict_fn : Callable[[pd.DataFrame], ArrayLike]
            The function which makes a prediction from a model. Not the model itself !
        dataset : pd.DataFrame
            The dataset on which tests are done. Should be the tests set or the
            inference test
        model_name : str
            Name of the model
        features : List[str]
            List of features used by the model to make a prediction and that are
            in the dataset argument
        cat_columns : Optional[List[str]]
            Name of categorical columns in the dataset, if any
        target : Optional[str]
            Name of the target column in the dataset, if present
        verbose: Optional[bool]
            If False (as default) giskard loggers will be suppressed
        """
        self.model_predict_fn = model_predict_fn
        self.dataset = dataset
        self.model_name = model_name
        self.features = features
        self.cat_columns = cat_columns
        logger.info(f"All Features: {dataset.columns}")
        logger.info(f"Cat Features: {cat_columns}")
        self.target = target

        self.scan_results = None

        self.giskard_dataset = self._wrap_giskard_dataset()
        self.giskard_model = self._wrap_giskard_model()
        
        self.verbose = verbose
        self._manage_verbosity()
        

    def _manage_verbosity(self) -> None:
        """Giskard is very verbose (even using lowest verbosity settings)
        We can manually filter the logs in order to still see a well organized output
        In case of error of unexpected behaviour from Giskard, use the logs!
        """
        if not self.verbose:
            giskard_loggers = [
                'giskard.datasets.base',
                "giskard.utils.logging_utils",
                'giskard.scanner.logger',
                "giskard.core.suite"
            ]
            for logger_name in giskard_loggers:
                logging.getLogger(logger_name).setLevel(logging.WARNING)

    @abstractmethod
    def _get_recommanded_scan_params(self) -> Dict[str, Any]:
        """Generate the Giskard scan configuration with the recommanded detectors
        """
        raise NotImplementedError

    def _wrap_giskard_dataset(
        self,
        **kwargs
    ) -> gsk.Dataset:
        """Wrap the dataset into a giskard object. The dataset should be the testing
        dataset or an inference dataset
        Parameters
        ----------
        **kwargs: Dict[str, Any]
            Optional arguments to pass to the Dataset constructor
        """
        giskard_dataset=Dataset(
            df=self.dataset,
            target=self.target,
            cat_columns=self.cat_columns,
            **kwargs
        )
        return giskard_dataset

    @abstractmethod
    def _wrap_giskard_model(self):
        raise NotImplementedError

    def run_scan(
        self,
        use_recommanded_params: bool = False,
        params: Optional[Dict[str, Any]] = {},
        **kwargs
    ) -> BaseGiskardEvaluator:
        """Runs the Giskard scan method on the model and the dataset.
        You can use the recommanded parameters for the scan or let it like this
        to have the full scan.
        If you created the GiskardEvaluator object without target you can still run this method,
        but the amount of exploration and proposed tests will be inferior.
        You can check this documentation for further details:
        https://docs.giskard.ai/en/stable/open_source/scan/advanced_scan/index.html
        
        Parameters
        ----------
        use_recommanded_params : bool, optional
            Use the recommanded parameters for the scan which are specific to the
            GiskardEvaluator class
            , by default False
        params : Optional[Dict[str, Any]], optional
            Parameters of the scan, by default {}, it means a full scan
            
        Example
        -------
        >>> from my_project.ml import GiskardEvaluator
        >>> giskard_evaluator = GiskardEvaluator(
        ...    ...
        )
        >>> params = {
        ...    "spurious_correlation": dict(min_slice_size=0.01),
        ...    "ethical_bias": dict(output_sensitivity=0.5)
        }
        >>> giskard_evaluator.run_scan(params=params)
        >>> giskard_evaluator.scan_results_to_mlflow()
        """
        if use_recommanded_params:
            params = self._get_recommanded_scan_params()
        self._scan_results = gsk.scan(
            self.giskard_model,
            self.giskard_dataset,
            params=params,
            **kwargs
        )

        return self

    def get_scan_results(self) -> ScanReport:
        return self._scan_results

    def get_tests_results_from_scan(self, suite_name: str = "My Giskard Suite"):
        """Generate the test suite from the scan results and run it.
        The run_scan must have been done before being able to run the method
        Example
        -------
        >>> from my_project.ml import GiskardEvaluator
        ...
        >>> giskard_evaluator = GiskardEvaluator(
        ...      ...
        ... )
        ...
        >>> giskard_evaluator.run_scan(params=params)
        >>> tests_results = giskard_evaluator.get_tests_results_from_scan()
        """
        if self._scan_results:
            test_suite = self._scan_results.generate_test_suite(suite_name)
            return test_suite.run(self.verbose)
        else:
            raise AttributeError("""
                You need to run the scan first, use the run_scan() method to do it."""
            )

    def scan_results_to_mlflow(self) -> None:
        """Send the scan results to mlflow as artifacts.
        The run_scan must have been done before being able to run the method
        Example
        -------
        >>> from my_project.ml import GiskardEvaluator
        ... giskard_evaluator = GiskardEvaluator(
        ...     ...
        ... )
        ...
        >>> params = {
        ...     "spurious_correlation": dict(min_slice_size=0.01),
        ...     "ethical_bias": dict(output_sensitivity=0.5)
        ... }
        ...
        >>> giskard_evaluator.run_scan(params=params)
        >>> giskard_evaluator.scan_results_to_mlflow()
        """
        if self._scan_results:
            self._scan_results.to_mlflow()
        else:
            raise AttributeError("""
                You need to run the scan first, use the run_scan() method to do it."""
            )

    @staticmethod
    def get_df_report_from_mlflow_artifact(
        run_id: str,
        scan_summary_path: str
    ) -> pd.DataFrame:
        """
        After doing a run_scan that sends the results to mlflow, you can get the
        scan summary from the mlflow artifacts as a pandas dataframe
        Parameters
        ----------
        run_id : bool, optional
            Run_id of the mlflow run where the run scan has been done
        scan_summary_path : Optional[Dict[str, Any]], optional
            The path must be the path of the scan summary from the giskard run
            in the mlflow artifacts
        """
        artifact_uri = mlflow.get_run(run_id).info.artifact_uri
        scan_summary_path = f"{artifact_uri}/{scan_summary_path}"
        report_json = mlflow.artifacts.load_dict(scan_summary_path)

        if report_json is None:
            raise FileNotFoundError(f"""
                Giskard scan ('{scan_summary_path}') not found in the mlflow artifacts
                of the run {run_id}.
            """)

        return pd.DataFrame(
            data=report_json["data"],
            columns=report_json["columns"]
        )

    def get_scan_metrics_from_mlflow_artifacts(
        self,
        run_id: str,
        model_id: str,
        scan_summary_path: str = "scan-summary.json"
    ) -> pd.DataFrame:
        """Get the metrics of the run_scan from mlflow.
        parameters
        ----------
        run_id : str
            Run_id of the mlflow run where the run scan has been done
        model_id : str
            The model id or version or id+version to identified the model.
            Must be the same as the one used in the prediction tables.
        Example
        -------
        >>> from my_project.ml import GiskardEvaluator
        >>> giskard_evaluator = GiskardEvaluator(
        ...     ...
        ... )
        >>> giskard_evaluator.run_scan(params=params)
        >>> giskard_evaluator.scan_results_to_mlflow()
        >>> scan_metrics = giskard_evaluator.get_scan_metrics_from_mlflow_artifacts()
        >>> spark_scan_metrics = spark.createDataframe(scan_metrics)
        >>> spark_scan_metrics.write.mode("append").format("delta").saveAsTable("giskard_metrics")
        """

        df_report = self.get_df_report_from_mlflow_artifact(run_id, scan_summary_path)

        # Check if df_report is empty
        if df_report.empty:
            # Create a pandas DataFrame with a single row of null values except for 'description'
            empty_data = {
                'domain': [None],
                'slicing_fn': [None],
                'transformation_fn': [None],
                'metric': [None],
                'deviation': [None],
                'description': ['No issues found in scanned model!'], 
            }
            df_report = pd.DataFrame(empty_data)
        
        current_timestamp = datetime.datetime.now()

        # Add the timestamp and the model id to the dataframe
        return (
            df_report
            .assign(model_id=model_id)
            .assign(timestamp=current_timestamp)
            # Without fillna we may have completely empty columns,
            # which will result in an error reading the table later
            .fillna("")
        )


@dataclass
class GiskardEvaluatorClassifier(BaseGiskardEvaluator):
    """
    Giskard allows Data Scientists to scan and assess their machine learning models
    in term of Robustness, Data Quality, Performance of sub-population and data drift.
     This class inherites the classe of the BaseGiskardEvaluator and implements its
    abstract methods. It specifically for classification models, the output must be
    a list all the possible classes with the probability for each
    
    Attributes
    ----------
    Look at the __init__ definition for the attributes
    Methods
    -------
    run_scan : GiskardEvaluatorClassifier
        Runs the Giskard scan method on the model and the dataset
    get_scan_results : giskard.scanner.report.ScanReport
        Get Giskard scan results
    get_tests_results_from_scan : giskard.core.suite.TestSuiteResult
        Generate the test suite from the scan results and run it
    scan_results_to_mlflow : None
        Send the scan results to mlflow as artifacts
    get_df_report_from_mlflow_artifact : pd.DataFrame
        Get the scan summary from the mlflow artifacts as a pandas dataframe
    get_scan_metrics_from_mlflow_artifacts : pd.DataFrame
        Get the metrics of the run_scan from mlflow
    
    Example
    -------
    >>> from my_project.ml import GiskardEvaluatorClassifier
    >>> giskard_evaluator = GiskardEvaluatorClassifier(
    ...    model_predict_fn=my_model.predict_proba,
    ...    dataset=df_test,
    ...    model_name="model",
    ...    features=["feature1", "feature2_cat", "feature3"],
    ...    cat_columns=["feature2_cat"],
    ...    target="target_0_1",
    ...    classification_labels=[0, 1]
    ... )
    >>> giskard_evaluator.run_scan()
    >>> giskard_evaluator.scan_results_to_mlflow()
    """
    def __init__(
        self,
        model_predict_fn: Callable[[pd.DataFrame], ArrayLike],
        dataset: pd.DataFrame,
        model_name: str,
        features: List[str],
        classification_labels: List[Any],
        cat_columns: Optional[List[str]] = None,
        target: Optional[str] = None,
        verbose: Optional[bool] = False
    ):
        """Instantiate a GiskardEvaluatorClassifier from the main components and wrap
        the dataset and the function used to make predictions.
        Parameters
        ----------
        model_predict_fn : Callable[[pd.DataFrame], ArrayLike]
            The function which makes a prediction from a model. Not the model itself !
            It must return a list of all the possible classes with the probability
            for each output of the dataset
        dataset : pd.DataFrame
            The dataset on which tests are done. Should be the tests set or the
            inference test
        model_name : str
            Name of the model
        features : List[str]
            List of features used by the model to make a prediction and that are
            in the dataset argument
        cat_columns : Optional[List[str]]
            Name of categorical columns in the dataset. Optional, for cases with
            no categorical columns
        target : Optional[str]
            Name of the target column in the dataset. If there is no target
            column (inference) it is still possible to create the evaluator
            and to run scan and tests, but the, the number of available options
            will be reduced.
        classification_labels : List[Any]
            An array the classification labels inside. If you use a scikit-learn
            model, you can use the classes_ attribute of the model to get it.
        verbose: Optional[bool]
            If False (as default) giskard loggers will be suppressed
        """
        self.classification_labels = classification_labels
        self.model_type = SupportedModelTypes.CLASSIFICATION

        super().__init__(
            model_predict_fn=model_predict_fn,
            dataset=dataset,
            model_name=model_name,
            features=features,
            cat_columns=cat_columns,
            target=target,
            verbose=verbose
        )

    def _get_recommanded_scan_params(self) -> Dict[str, Any]:
        """Generate the basic Giskard configuration with the recommanded detectors
        for a scan. You'll find these detectors
        - Performance bias detector : detect underperformance on sub-populations,
            allows to detect performance biases
        - Spurious correlation detector : detect if there's a data leakage in
        your feature. Basically, it detect a strong correlation between a feature
        and the target
        - ethical_bias : Use for textual data. Perturb the gender, nationnalities,
        or religious term and measure the predictions changes
        - overconfidence/underconfidence : Detect if the model is well calibrated.
        The score of a calibration mode is not a probability. If the model is calibrated
        so the score is a probability and it's meaningfull.
        To get further details about the params, you can see the doc here:
        https://docs.giskard.ai/en/stable/open_source/scan/advanced_scan/index.html
        """
        return {
            "performance_bias": {
                "metrics":  dict(
                    threshold=0.05,
                    metrics=["auc", "precision", "recall"]
                ),
                "min_slice_size": 0.05
            },
            "spurious_correlation": dict(min_slice_size=0.01),
            "ethical_bias": dict(output_sensitivity=0.5),
            "overconfidence": dict(max_dataset_size=100_000, threshold=0.05),
            "underconfidence": dict(max_dataset_size=100_000, threshold=0.05)
        }

    def _wrap_giskard_model(self) -> Model:
        """Wrap the function which makes prediction into a giskard object.
        Parameters
        ----------
        **kwargs: Dict[str, Any]
            Optional arguments to pass to the Dataset constructor
        """
        logger.info("Wrapping the model into Giskard object: Classifier")

        return Model(
            model=self.model_predict_fn,
            model_type=self.model_type,
            name=self.model_name,
            classification_labels=self.classification_labels,
            features=self.features,
        ) # type: ignore
        
        

@dataclass
class GiskardEvaluatorRegressor(BaseGiskardEvaluator):
    """
    Giskard allows Data Scientists to scan and assess their machine learning models
    in term of Robustness, Data Quality, Performance of sub-population and data drift.
    This class inherites the classe of the BaseGiskardEvaluator and implements its
    abstract methods. It specifically for regression models, the output must be
    continuous.
    
    Attributes
    ----------
    Look at the __init__ definition for the attributes
    Methods
    -------
    run_scan : GiskardEvaluatorRegressor
        Runs the Giskard scan method on the model and the dataset
    get_scan_results : giskard.scanner.report.ScanReport
        Get Giskard scan results
    get_tests_results_from_scan : giskard.core.suite.TestSuiteResult
        Generate the test suite from the scan results and run it
    scan_results_to_mlflow : None
        Send the scan results to mlflow as artifacts
    get_df_report_from_mlflow_artifact : pd.DataFrame
        Get the scan summary from the mlflow artifacts as a pandas dataframe
    get_scan_metrics_from_mlflow_artifacts : pd.DataFrame
        Get the metrics of the run_scan from mlflow
        
    Example
    -------
    >>> from my_project.ml import GiskardEvaluatorClassifier
    ... giskard_evaluator = GiskardEvaluatorClassifier(
    ...    model_predict_fn=my_model.predict_proba,
    ...    dataset=df_test,
    ...    model_name="model",
    ...    features=["feature1", "feature2_cat", "feature3"],
    ...    cat_columns=["feature2_cat"],
    ...    target="target_0_1",
    ...   classification_labels=[0, 1]
    ... )
    >>> giskard_evaluator.run_scan()
    >>> giskard_evaluator.scan_results_to_mlflow()
    """
    def __init__(
        self,
        model_predict_fn: Callable[[pd.DataFrame], ArrayLike],
        dataset: pd.DataFrame,
        model_name: str,
        features: List[str],
        cat_columns: Optional[List[Any]] = None,
        target: Optional[str] = None,
        verbose: Optional[bool] = False
    ):
        """Instantiate a GiskardEvaluatorRegressor from the main components and wrap
        the dataset and the function used to make predictions.
        Parameters
        ----------
        model_predict_fn : Callable[[pd.DataFrame], ArrayLike]
            The function which makes a prediction from a model. Not the model itself !
            It must return a continuous output for each rows of the dataset.
        dataset : pd.DataFrame
            The dataset on which tests are done. Should be the tests set or the
            inference test
        model_name : str
            Name of the model
        features : List[str]
            List of features used by the model to make a prediction and that are
            in the dataset argument
        cat_columns : Optional[List[str]]
            Name of categorical columns in the dataset. This is optional, since there
            are cases with no categorial columns
        target : Optional[str]
            Name of the target column in the dataset. If there is no target
            column (inference) it is still possible to create the evaluator
            and to run scan and tests, but the, the number of available options
            will be reduced.
        verbose: Optional[bool]
            If False (as default) giskard loggers will be suppressed
        """
        self.model_type = SupportedModelTypes.REGRESSION
        
        super().__init__(
            model_predict_fn=model_predict_fn,
            dataset=dataset,
            model_name=model_name,
            features=features,
            cat_columns=cat_columns,
            target=target,
            verbose=verbose
        )

    def _get_recommanded_scan_params(self) -> Dict[str, Any]:
        """Generate the basic Giskard configuration with the recommanded detector
        for a scan.
        - Performance bias detector : detect underperformance on sub-populations,
            allows to detect performance biases
        - Spurious correlation detector : detect if there's a data leakage in
        your feature. Basically, it detect a strong correlation between a feature
        and the target
        - ethical_bias : Use for textual data. Perturb the gender, nationnalities,
        or religious term and measure the predictions changes
        
        To get further details about the params, you can see the doc here:
        https://docs.giskard.ai/en/stable/reference/scan/detectors.html
        """
        return {
            "performance_bias": {
                "metrics":  dict(
                    threshold=0.05,
                    metrics=["mse", "mae"]
                ),
                "min_slice_size": 0.05
            },
            "spurious_correlation": dict(min_slice_size=0.01),
            "ethical_bias": dict(output_sensitivity=0.5)
        }

    def _wrap_giskard_model(self) -> Model:
        """Wrap the function which makes prediction into a giskard object.
        Parameters
        ----------
        **kwargs: Dict[str, Any]
            Optional arguments to pass to the Dataset constructor
        """
        logger.info("Wrapping the model into Giskard object: Regressor")
        return Model(
            model=self.model_predict_fn,
            model_type=self.model_type,
            name=self.model_name,
            features=self.features,
        ) # type: ignore