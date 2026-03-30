
from pathlib import Path
import os
import json
import base64
import requests

from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs, sql
from pyspark.sql import SparkSession
from loguru import logger
from typing import List


class EmailSender:
    
    def __init__(self, spark: SparkSession) -> None:
        """Class for sending custom mails from code

        Args:
            spark (SparkSession): spark session of the Task
        """
        self.spark = spark
    
    def send_email(self, url: str, mail_to: List[str]= [], subject: str = "", mail_body: str = "", attached_files: List[str] | None = None) -> None:
        """Method we use to send an email

        Args:
            url (str): url related to secret Logic-Apps-lakehouse-sendmail-url
            mail_to (List[str], optional): receiver(s) of the email. Defaults to "".
            subject (str, optional): subject of the email. Defaults to "".
            mail_body (str, optional): content of the email. Defaults to "".
            attached_files (List[str] | None, optional): attachments on databricks. Defaults to None.

        Raises:
            Exception: raises exception when email is not sent
        """

        attachments = []
        headers = {'content-type': 'application/json'}
        
        # a payload for each receiver
        payloads = []
        
        if(attached_files != None):
            for file_path in attached_files:

                # If file is located on Azure Cloud Storage
                if file_path.startswith('abfss://'):
                    file_name = os.path.basename(file_path)
                    df = self.spark.read.format("binaryFile").load(file_path)
                    attachments.append({"Name": file_name, "ContentBytes": base64.b64encode(bytes(df.first()['content'])).decode("utf-8")})
                else:
                    file_name = os.path.basename(file_path)
                    with open(file_path, "rb") as f:
                        file_content = f.read()
                    attachments.append({"Name": file_name, "ContentBytes": base64.b64encode(file_content).decode("utf-8")})

            # multiple receivers
            for receiver in mail_to:
                data = {
                    "mail_to_send": receiver,
                    "subject": subject,
                    "message": mail_body,
                    "Attachments": attachments
                }
                payloads.append(data)
        else:
            for receiver in mail_to:
                data = {
                        "mail_to_send": mail_to,
                        "subject": subject,
                        "message": mail_body
                    }
                payloads.append(data)
        
        # sending the emails
        for payload in payloads:
            result = requests.post(url, data=json.dumps(payload), headers=headers)
            
            if result.status_code == 200:
                logger.info(f"Email sent successfully to: %s" % payload['mail_to_send'])
            else:
                logger.info("Error while sending mail: %s to %s" % (result.text, payload['mail_to_send']))
                raise Exception("Error while sending mail: %s to %s" % (result.text, payload['mail_to_send']))


class AlertsGenerator:
    def __init__(
        self,
        catalog: str,
        schema: str,
        sql_files_path: str,
        sql_queries_path: str,
        sql_alerts_path: str,
        target: str,
        warehouse_id: str,
        user_short_name: str,
        business_domain: str,
        bundle_name: str,
        workspace_client: WorkspaceClient,
        sql_alerts_mailing_list: dict,
        permission_level_workflow: str,
        role: str
    ):
        """ 
        This class is a helper for Alerts generation. Give input configuration, 
        and with the hypotesis that you developer the queries following the doc00 tips
        you will just have to call one method to create all your alerts.

        Args:
            catalog (str): the catalog where your tables are for SQL queries
            schema (str): the schema where your tables are for SQL queries
            sql_files_path (str): input path to the folder with sql files
            sql_queries_path (str): folder where Databricks SQL queries will be stored
            sql_alerts_path (str): folder where Databricks SQL alerts will be stored
            target (str): target of bundle deploy
            warehouse_id (str): warehouse id to compute queries
            user_short_name (str): user short name, used to create scheduled jobs
            business_domain (str): business domain, used to create scheduled jobs
            bundle_name (str): name of the project, used to create scheduled jobs
            workspace_client (WorkspaceClient): databricks workspace client to use
            sql_alerts_mailing_list (dict): dict with mail addresses
                it should only have two keys (user_name and destination_id)
                both keys should have a list of strings as values
            permission_level_workflow (str): the permissions of the new scheduled jobs
            role (str): the role of the new scheduled jobs
        """
        self.catalog = catalog
        self.schema = schema
        self.sql_files_path = sql_files_path
        self.sql_queries_path = sql_queries_path
        self.sql_alerts_path = sql_alerts_path
        self.target = target
        self.warehouse_id = warehouse_id
        self.user_short_name = user_short_name
        self.business_domain = business_domain
        self.bundle_name = bundle_name
        self.workspace_client = workspace_client
        self.sql_alerts_mailing_list = sql_alerts_mailing_list
        self.permission_level_workflow = permission_level_workflow
        self.role = role

    @staticmethod
    def _read_sql_query(self, path_to_file: Path) -> str:
        """Read sql file from input path_to_file, formats the paramters and returns string
           We need the parameters to manage different targets (usually catalog and schema)

        Args:
            path_to_file (Path): string to specific input sql file in Workspace

        Returns:
            str: string with sql content, already formatted with parameters
        """
        with open(path_to_file, 'r') as file:
            sql_query = file.read()
            # injecting kwargs if not None in the string content of query
            kwargs = {
                'catalog':self.catalog,
                'schema': self.schema
            }
            logger.info(f"------using parameters {kwargs}")
            if kwargs is not None:
                sql_query = sql_query.format(**kwargs)
        return sql_query
        
    def _create_sql_query_from_content(
        self,
        query_content: str,
        filename: str
    ) -> str:
        """Create a Databricks SQL query from a string variable with the content of
        the query.
        Databricks resource.

        Look at this doc to configure your job:
        https://databricks-sdk-py.readthedocs.io/en/latest/workspace/sql/queries.html
        
        Args:
            query_content (str): string content of sql query
            filename (str): name of the query file

        Returns:
            str: unique id of the new Databricks query
        """
        w: WorkspaceClient = self.workspace_client

        # Prepare workspace (we need folder for queries, or we'll get an exception)
        if not os.path.exists(self.sql_queries_path):
            os.mkdir(self.sql_queries_path)
            logger.info("------creating sql queries folder at {0}".format(self.sql_queries_path))

        query = w.queries.create(
            query=sql.CreateQueryRequestQuery(
                display_name=f'{self.target}_{self.bundle_name}_{filename[:-4]}',
                warehouse_id=self.warehouse_id,
                description="query from SDK",
                query_text=query_content,
                parent_path=self.sql_queries_path
            )
        )
        return query.id        
        
    def _create_alert_attached_to_sql_query(
        self,
        sql_query_id: str,
        filename: str,
        seconds_to_rearm: int
    )-> str:
        """Create a Databricks Alert from a Databricks SQL query id
             
        Look at this doc to configure your job:
        https://databricks-sdk-py.readthedocs.io/en/latest/workspace/sql/alerts.html
        
        Args:
            sql_query_id (str): unique id of the databricks query to use
            filename (str): name of the query file
            seconds_to_rearm (int): min time between two consecutive alerts

        Returns:
            str: unique id of the new Databricks alert
        """
        w: WorkspaceClient = self.workspace_client
        # Prepare workspace (if we do not create the folder for the dashboard, we'll get an exception)
        if not os.path.exists(self.sql_alerts_path):
            os.mkdir(self.sql_alerts_path)
            logger.info("------creating sql alerts folder at {0}".format(self.sql_alerts_path))

        alert = w.alerts.create(
            alert=sql.CreateAlertRequestAlert(
                # Change the condition based on your needs
                # In this case: alert raised if flg_alert (query final result) is True
                condition=sql.AlertCondition(
                    operand=sql.AlertConditionOperand(
                        column=sql.AlertOperandColumn(name="alert_flag")
                    ),
                    op=sql.AlertOperator.EQUAL,
                    threshold=sql.AlertConditionThreshold(
                        value=sql.AlertOperandValue(
                            bool_value=True
                        )
                    )
                ),
                display_name=f"{self.target}_{self.bundle_name}_{filename[:-4]}",
                query_id=sql_query_id,
                parent_path=self.sql_alerts_path,
                notify_on_ok=True,
                seconds_to_retrigger=seconds_to_rearm
            )
        )
        return alert.id
    
    def _check_delete_old_job(self, job_name: str) -> None:
        """Given a job name, checks if it exists and delete it
           Why? We do this to avoid having multiple instance of the same job

        Args:
            job_name (str): full name of the job to check and eventually delets
            
        Returns:
            None
        """
        w: WorkspaceClient = self.workspace_client
        jobs_list = w.jobs.list(name=job_name)
        for x in jobs_list:
            print(f"------deleting old job with id {x.job_id}")
            w.jobs.delete(x.job_id)

    def _create_scheduled_job_for_alert(
        self,
        alert_id: str,
        filename: str,
        scheduling: str,
        timezone: str
    ) -> None:
        """Create a scheduled job which runs the alert
        
        Look at this doc to configure your job:
        https://databricks-sdk-py.readthedocs.io/en/latest/workspace/jobs/jobs.html
        
        Args:
            alert_id (str): unique id of the databricks alert to use
            filename (str): name of the query file
            scheduling (str): chrono expression used to schedule the job
            timezone (str): timezone id of the chrono expression, used for scheduling

        Returns:
            None : we create the new job and do not return anything
        """
        w: WorkspaceClient = self.workspace_client

        # Prepare job name with usual structure
        job_name = "{0}_{1}_alert_{2}".format(
            self.business_domain,
            self.bundle_name,
            filename[:-4]
        ).lower()
        
        prefix = ""
        # Mimick "development" mode: if we are in lab-personal or dev add dev tag to name
        if self.target in ["lab-personal", "dev"]:
            prefix = "[dev {0}] ".format(self.user_short_name)
            
        sufix = ""
        # Mimick integration test mode: if we are in int add sufix at the end of name
        if self.target in ["int"]:
            sufix = "_integration_test"
            
        job_name = prefix + job_name + sufix
        logger.info("------using job name: {0}".format(job_name))
        
        # Prepare tags
        tags = {
                "project": self.bundle_name,
                "target": self.target,
                "objective": "alert"
        }
        # Mimick "development" mode: if we are in lab-personal or dev add dev tag
        if self.target in ["lab-personal", "dev"]:
            tags["dev"] = "{0}".format(self.user_short_name)
        # Mimick integration test mode: if we are in int add specific tag
        if self.target in ["int"]:
            tags["test"] = "integration"
        
        
        # Prepare permissions for new job.
        # If target is "individual", we select a username
        # If target is "shared", we select a groupname
        if self.target in ["lab-personal", "dev"]:
            access_control_list = [jobs.JobAccessControlRequest(
                user_name=self.role,
                permission_level=jobs.JobPermissionLevel["IS_OWNER"]
            )]
        else:
            access_control_list = [jobs.JobAccessControlRequest(
                group_name=self.role,
                permission_level=jobs.JobPermissionLevel[self.permission_level_workflow]
            )]
            
        self._check_delete_old_job(job_name=job_name)
            
        job = w.jobs.create(
            name = job_name,
            tasks=[
                jobs.Task(
                    description=f"Alert for {job_name}",
                    sql_task=jobs.SqlTask(
                        warehouse_id=self.warehouse_id,
                        alert=jobs.SqlTaskAlert(
                            alert_id=alert_id,
                            subscriptions=[
                                jobs.SqlTaskSubscription(user_name=user_mail)
                                for user_mail in self.sql_alerts_mailing_list.get("user_name", [])
                            ] + [
                                jobs.SqlTaskSubscription(destination_id=dest_id)
                                for dest_id in self.sql_alerts_mailing_list.get("destination_id", [])
                            ]
                        )
                    ),
                    task_key="run_alert",
                    timeout_seconds=0
                )
            ],
            # Set schedule of job to the input quartz_cron_expr
            schedule=jobs.CronSchedule(
                quartz_cron_expression=scheduling, 
                timezone_id=timezone
            ),
            # Set permissions of new job to the ones of the current job
            access_control_list=access_control_list,
            # Set the tags of the new job, just like the ones of the current job + objective: alert
            tags=tags
        )
        logger.info("------Created job: {0}".format(job.job_id))

    def _create_alert(
        self, 
        path_sql: str, 
        filename: str, 
        scheduling: str,
        timezone: str,
        seconds_to_rearm: int
    ) -> None:
        """Process a single SQL file: create Databricks query, alert and scheduled job
        
        Args:
            path_sql (str): path to input SQL file
            filename (str): name of the query file
            scheduling (str): chrono expression used to schedule the job
            timezone (str): timezone id of the chrono expression, used for scheduling
            seconds_to_rearm (int): min time between two consecutive alerts

        Returns:
            None : we process the SQL file, but do not return anything
        """
        # Read SQL content from file and use parameters
        logger.info("---Reading SQL content from file")
        sql_query_content = self._read_sql_query(self, path_sql)
        # Create Databricks SQL query from SQL string
        logger.info("---Creating Databricks SQL query")
        sql_query_id = self._create_sql_query_from_content(sql_query_content, filename)
        # Create Databricks alert using Databricks SQL query
        logger.info("---Creating Databricks SQL alert")
        alert_id = self._create_alert_attached_to_sql_query(sql_query_id, filename, seconds_to_rearm)
        # Create Databricks scheduled job from Databricks alert
        logger.info("---Creating Databricks scheduled job")
        self._create_scheduled_job_for_alert(alert_id, filename, scheduling, timezone)

    def create_alerts(
        self, 
        sql_files_path: str, 
        schedulings: dict = {},
        timezone: str = "UTC",
        seconds_to_rearm: dict = {}
    ):
        """Process all files in the input folder
        
        Args:
            sql_files_folder (str): path to input folder with SQL files to process
            schedulings (dict): dictionary containing the schedulings in format "filename": "chrono"
                Note that "filename" should not include the ".sql"
                Defaults to run everyday at 12.00PM if scheduling is not provided for "filename"
            timezone (str): ID of the desired timezone for scheduling
                Defaults to UTC
            seconds_to_rearm (dict): same structure as scheduling ("filename": value).
                Indicates how much time between two consecutive triggers
                Example: value is 60 seconds.
                    - First trigger fired.
                    - Second trigger fired before 60 seocnds passed (no alert is sent)
                    - Third trigger fired after 24 hours (alert is sent!)
                Note: it's not an automatic re-alert time, it's a permission to send a new fired alert.
                Note: putting 0 means that new alerts can't be sent after the first one.
                Will default to 60 seconds if not provided for "filename"

        Returns:
            None : we process all the SQL files, but do not return anything
        """
        for filename in os.listdir(sql_files_path):
            path_sql = os.path.join(sql_files_path, filename)
            logger.info(f"Working on input file {filename}")
            # Put default value if scheduling incorrect or not provided
            if filename[:-4] not in schedulings.keys():
                schedulings[filename[:-4]] = "0 0 12 1/1 * ? *"
            if filename[:-4] not in seconds_to_rearm.keys():
                seconds_to_rearm[filename[:-4]] = 60
            self._create_alert(
                path_sql, 
                filename, 
                schedulings[filename[:-4]], 
                timezone, 
                seconds_to_rearm[filename[:-4]]
            )
