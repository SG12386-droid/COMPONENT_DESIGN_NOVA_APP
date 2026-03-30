# Databricks notebook source
# cell 1 : Autoreload, so each time you've made modifications in local python/yml file, you don't need to restart the notebook
%load_ext autoreload
%autoreload 2

# COMMAND ----------

# cell 2 : Config import path
import os
import sys
from pathlib import Path

project_name = 'your_project_name'
target = 'your_dev_target' #example lab_personal

user_name = dbutils.notebook.entry_point.getDbutils().notebook().getContext().userName().get()
user_name_short = user_name.split('@')[0]

repo_path = os.path.abspath(f'/Workspace/Users/{user_name}/.bundle/{project_name}/{target}/files/src')
conf_path = os.path.join(repo_path, "conf/workflows/first_workflow.yml")

sys.path.insert(0, repo_path)

# COMMAND ----------

# cell 3 : Test import path
from your_python_module.workflows.first_workflow import your_task_filename
print(your_task_filename.__file__)
