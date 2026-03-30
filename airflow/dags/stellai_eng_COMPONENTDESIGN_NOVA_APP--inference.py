import os
from datetime import datetime

import pendulum
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator

from airflow import DAG
from airflow.models import Variable

import pytz
import requests
import logging
from collections import OrderedDict

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------
#                          Variables
# ---------------------------------------------------------------
DAG_ID = os.path.splitext(os.path.basename(__file__))[0]
DOMAIN = DAG_ID.split("--")[0].split("_")[1]
DATABRICKS_CONN_ID = f'databricks_{DOMAIN}' # databricks_afs

default_args = {
    'owner': DOMAIN,
    'depends_on_past': False,
    'catchup_by_default': False
}

# --------------------------------------------------------------------------
#                    Teams Notification functions
# --------------------------------------------------------------------------
# Teams Webhook status URL
# Speficic to the project, you can set the webhook URL configured in your Teams channel
status_webhook_url_stage = None
status_webhook_url_prod = None

# --------------------------------------------------------------------------
# DO NOT MODIFY BELOW CODE
# --------------------------------------------------------------------------

# Get current Target environment
dbt_default_var = {"dbt_env": "dev", "snowflake_users": {}}
dbt_vars = Variable.get("dbt_var", deserialize_json=True, default_var=dbt_default_var)
TARGET_ENV = dbt_vars.get("dbt_env", "dev")

def format_webhook_url(webhook_url_stage, webhook_url_prod, target_env):
    """ 
    Set the webhook URL depending on the target environment.
    
    Args:
        webhook_url_stage (str): The webhook URL for the staging environment.
        webhook_url_prod (str): The webhook URL for the production environment.
        target_env (str): The target environment, either "prod" or "stage".
    
    Returns:
        str: The formatted webhook URL for the specified environment, or None if the environment is not recognized.
    """
    if target_env == "prod":
        webhook_url = webhook_url_prod
    elif target_env == "stage":
        webhook_url = webhook_url_stage
    else:
        return None

    return webhook_url

# Set the status webhook URL depending on the target environment (optional)
status_webhook_url = format_webhook_url(status_webhook_url_stage, status_webhook_url_prod, TARGET_ENV)

# Set the alert webhook URL depending on the target environment from Airflow environment varible
alert_webhook_url = Variable.get("stellai_run_teams_webhooks", deserialize_json=True, default_var=None)
alert_webhook_url = alert_webhook_url.get(DOMAIN, None)

# ===================================================================================================
#                     Functions to send a simple message as notification
#
# How to : 
#   - call the function send_message(webhook_url, message, project_name) in the callback function
# Example :
#   def dag_success_callback_simple_msg(context):
#     params = context.get("params", {})
#     if status_webhook_url is not None:
#       send_message(webhook_url=status_webhook_url, message="Pipeline runs successfuly", project_name=params['project_name'])
# ===================================================================================================

def create_adaptive_card_message(message, project_name=None):
    """
    Create an adaptive card message with the message.
    
    Args:
        message (str): The message.
        project_name (str): Name of the project.
    """

    # Get the local timezone
    local_tz = pytz.timezone('Europe/Paris')  
    # Get the current date and time in local timezone
    current_datetime = datetime.now(local_tz)
    current_date = current_datetime.strftime("%Y-%m-%d")
    current_time = current_datetime.strftime("%H:%M:%S")

    # Build the body dynamically for each status
    body = [
        {
            "type": "TextBlock",
            "text": f"[{current_date}] {project_name} Status: {message}",
            "size": "large",
            "weight": "bolder"
        }
    ]

    adaptive_card = {
        "type": "AdaptiveCard",
        "body": body,
        "version": "1.5",
        "msteams": {
            "width": "Full"
        }
    }
    return adaptive_card 

def send_adaptive_card_message(webhook_url, adaptive_card_message):
    """
    Send an Adaptive Card message to Microsoft Teams using the provided webhook URL.
    Args:
        webhook_url (str): The webhook URL to send the message to.
        adaptive_card_message (dict): The Adaptive Card message to send."""
    message = {
        "type": "message",
        "attachments": [
            {
                "contentType": "application/vnd.microsoft.card.adaptive",
                "content": adaptive_card_message
            }
        ]
    }

    headers = {"Content-Type": "application/json"}
    response = requests.post(webhook_url, json=message, timeout=10, headers=headers)
    if response.status_code == 200:
        logger.info("Adaptive Card message sent successfully to Teams!")
    else:
        logger.error(f"Failed to send Adaptive Card message to Teams. Status code: {response.status_code}")

def send_message(webhook_url, message, project_name=None):
    """
    Send a simple message to Teams using an Adaptive Card message.
    Args:
        webhook_url (str): The webhook URL to send the message to.
        message (str): The message to send.
        project_name (str): Name of the project.
    """
    send_adaptive_card_message(webhook_url, create_adaptive_card_message(message, project_name))

# ===================================================================================================
# END                 Functions to send a simple message as notification
# ===================================================================================================

# ===================================================================================================
#                     Functions to send a message with the status of each step
# ===================================================================================================
def get_overall_status(list_tasks):
    """ Determine the overall status of the job based on all tasks statuses."""
    # Determine the overall status
    overall_status = None
    for status in list_tasks.values():
        if status == "failed":
            overall_status = "❌ Failed"
            break
        if status == "running" and overall_status != "❌ Failed":
            overall_status = "🔄 In Progress"
        if status is None and overall_status is None:
            overall_status = "⏳ Pending"

    if overall_status is None:
        nb_status_ok = 0
        for status in list_tasks.values():
            if status == "success":
                nb_status_ok += 1

        if nb_status_ok == len(list_tasks):
            overall_status = "✔ Success"
        else:
            overall_status = "🔄 In Progress"
    
    return overall_status

def create_adaptive_card(list_tasks, project_name=None):
    """
    Create an adaptive card message based on the status of each step.
    
    Args:
        list_tasks (dict): Dictionary containing the status of each step.
        project_name (str): Name of the project.
    """

    # Get the local timezone
    local_tz = pytz.timezone('Europe/Paris')  
    # Get the current date and time in local timezone
    current_datetime = datetime.now(local_tz)
    current_date = current_datetime.strftime("%Y-%m-%d")
    current_time = current_datetime.strftime("%H:%M:%S")

    # Determine the overall status
    overall_status = get_overall_status(list_tasks)

    # Determine the color based on the status
    def get_color(status):
        if status == "✔":
            return "good"
        elif status == "❌":
            return "warning"
        else:
            return "default"
    
    # Add current step mark
    def get_current_step_mark(status):
        return "➡️" if status == "🔄" else "\u00A0\u00A0\u00A0\u00A0\u00A0"

    def get_timestamp(step):
        return f"[{current_time} CET]" if status == "🔄" else ""
    
    # Build the body deginning by the overall status
    body = [
        {
            "type": "TextBlock",
            "text": f"[{current_date}] {project_name} Status: {overall_status}",
            "size": "large",
            "weight": "bolder"
        }
    ]

    # Build the body dynamically for each status
    step_num = 1
    for task, status in list_tasks.items():
        if status is None:
            status = "⏳"
        elif status == "running":
            status = "🔄"
        elif status == "failed":
            status = "❌"
        elif status == "success":
            status = "✔"
        body.append({
            "type": "TextBlock",
            "text": f"{get_current_step_mark(status)} {status} {step_num} - {task} {get_timestamp(status)}",
            "color": get_color(status)
        })
        step_num += 1

    adaptive_card = {
        "type": "AdaptiveCard",
        "body": body,
        "version": "1.5",
        "msteams": {
            "width": "Full"
        }
    }
    return adaptive_card 


def send_pipeline_status(webhook_url, list_tasks, project_name=None):
    """
    Send the pipeline status to Teams using an Adaptive Card message.
    Args:
        webhook_url (str): The webhook URL to send the message to.
        list_tasks (list): List of step names in the DAG.
        project_name (str): Name of the project.
    """
    send_adaptive_card_message(webhook_url, create_adaptive_card(list_tasks, project_name=project_name))


# ===================================================================================================
# END                 Functions to send a message with the status of each step
# ===================================================================================================

def _get_all_task_statuses(dag_run):
    """Helper function to get status of all tasks in a DAG run."""
    all_statuses = {}
    for ti in dag_run.get_task_instances():
        all_statuses[ti.task_id] = ti.current_state()
    return all_statuses

def get_tasks_status(context):
    dag_run = context.get('dag_run')

    all_tasks_statuses = None
    task_statuses = {}
    if dag_run:
        all_tasks_statuses = _get_all_task_statuses(dag_run)
        logger.info(f"All tasks statuses: {all_tasks_statuses}")
        for task_id, status in all_tasks_statuses.items():
            logger.info(f"  Task: {task_id}, Status: {status}")
            task_statuses[task_id] = status

    # Order the list of tasks based on the order defined in the DAG
    params = context.get("params", {})
    ordered_task_statuses = OrderedDict()
    for task_id in eval(params['list_tasks']):
        ordered_task_statuses[task_id] = task_statuses.get(task_id)
    
    return ordered_task_statuses

# ===================================================================================================
#                          Callbacks for DAG and steps
# ===================================================================================================
def dag_success_callback(context):
    """
    Callback function to be called when the DAG is successfully completed.
    This function sends a message to Teams with the status of all steps.

    Args:
        context (dict): The context dictionary provided by Airflow, containing information about the DAG run.
    """
    ordered_task_statuses = get_tasks_status(context)
    params = context.get("params", {})
    if status_webhook_url is not None:
        send_pipeline_status(webhook_url=status_webhook_url, list_tasks=ordered_task_statuses, project_name=params['project_name'])

def dag_success_callback_simple_msg(context):
    """
    Callback function to be called when the DAG is successfully completed.
    This function sends a simple text message to Teams.

    Args:
        context (dict): The context dictionary provided by Airflow, containing information about the DAG run.
    """
    params = context.get("params", {})
    if status_webhook_url is not None:
        send_message(webhook_url=status_webhook_url, message="Pipeline runs successfuly", project_name=params['project_name'])

def step_wip_callback(context):
    """
    Callback function to be called when a step is in progress.
    
    Args:
        context (dict): The context dictionary provided by Airflow, containing information about the DAG run.
    """
    ordered_task_statuses = get_tasks_status(context)
    
    task_instance = context.get('task_instance')
    if task_instance.task_id in ordered_task_statuses:
        params = context.get("params", {})
        if status_webhook_url is not None:
            send_pipeline_status(webhook_url=status_webhook_url, list_tasks=ordered_task_statuses, project_name=params['project_name'])


def step_failure_callback(context):
    """
    Callback function to be called when a step fails.

    Args:
        context (dict): The context dictionary provided by Airflow, containing information about the DAG run.
    """
    ordered_task_statuses = get_tasks_status(context)
    task_instance = context.get('task_instance')
    ordered_task_statuses[task_instance.task_id] = "failed"
    params = context.get("params", {})
    if status_webhook_url is not None:
        send_pipeline_status(webhook_url=status_webhook_url, list_tasks=ordered_task_statuses, project_name=params['project_name'])
    if alert_webhook_url is not None:
        send_pipeline_status(webhook_url=alert_webhook_url, list_tasks=ordered_task_statuses, project_name=params['project_name'])


def step_success_callback(context):
    """
    Callback function to be called when a step ends successfuly.

    Args:
        context (dict): The context dictionary provided by Airflow, containing information about the DAG run.
    """
    ordered_task_statuses = get_tasks_status(context)
    task_instance = context.get('task_instance')

    # Mark the current task as successful only if it is in the list of monitored tasks 
    if task_instance.task_id in ordered_task_statuses:
        ordered_task_statuses[task_instance.task_id] = "success"  # Mark the current task as successful

        # Check if any task is still running, it is used to send a message if a parallel task is still running otherwise the callback on the next task will send the message
        for task_id, status in ordered_task_statuses.items():
            if status == "running" and task_instance.task_id != task_id:
                params = context.get("params", {})
                if status_webhook_url is not None:
                    send_pipeline_status(webhook_url=status_webhook_url, list_tasks=ordered_task_statuses, project_name=params['project_name'])
                break

# ===================================================================================================
# END                 Callbacks for DAG and steps
# ===================================================================================================

# ---------------------------------------------------------------
#                          DAG
# ---------------------------------------------------------------

# Set the different name of task, used in Teams notification (one entry by task)
project_name = "COMPONENTDESIGN_NOVA_APP"

with DAG(
    DAG_ID,
    start_date = datetime(2024, 1, 1, tzinfo=pendulum.timezone('Europe/Amsterdam')), # need to be fixed
    schedule_interval = None,#'@weekly', # need to changed with some triggers
    default_args = default_args,
    on_success_callback=dag_success_callback,
) as dag:

    dag_inference = DatabricksRunNowOperator(
        task_id = 'inference',
        job_id = '{{COMPONENTDESIGN_NOVA_APP_training}}',
        databricks_conn_id = DATABRICKS_CONN_ID,
        on_execute_callback=step_wip_callback,
        on_failure_callback=step_failure_callback,
        on_success_callback=step_success_callback,
    )

# ---------------------------------------------------------------
#                          Task Dependencies
# ---------------------------------------------------------------
dag_inference

# ------------------------------------------------------------------------------------------------------------
#  Teams notification : manage status combination depending of the number of tasks in the DAG
# ------------------------------------------------------------------------------------------------------------
# Get the list of task_ids in the order they are triggered (topological order)
ordered_task_ids = [task.task_id for task in dag.topological_sort()]

# Set the list of the list of monitored tasks if you don't want to monitor all tasks in the DAG
# If you want to monitor all tasks in the DAG, let list_step_names to None
# list_step_names = ['dag_inference']
list_step_names = None # Set to None to monitor all tasks in the DAG

list_tasks = list_step_names
if list_step_names is None:
    list_tasks = ordered_task_ids

dag.params["list_tasks"] = str(list_tasks)
dag.params["project_name"] = project_name