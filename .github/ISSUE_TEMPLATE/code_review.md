---
name: Code Review
about: Request a code review
title: ""
labels: code
assignees: ""

---

Steps:
1. Fill the checklist bellow
2. Complete the [ppt template Code Review](https://shiftup.sharepoint.com/:p:/r/sites/ictdata/Shared%20Documents/20%20-%20AI%20%26%20GenAI/Technical/Technical_Environment/Code%20Review/Template_Code_Review.pptx?d=wba3216aaec3346ef97c60fb546e046eb&csf=1&web=1&e=KxlV7q)
3. Contact the MLE Tech lead (Hugo Sechier) and the DE Tech lead (Wang Chen).

# Checklist

Checklist
| Done | MVP/Indus | Topic    | Task |
|------|-----------|----------|------|
| N    | MVP       | Workflow | Create a Training task and a Inference task from the code of the POC. Do not forget to use same input for training & inference task (feature engineering has to be share) |
| N    | MVP       | Workflow | Check the cluster configuration for all of your workflow and use only the necessary in term CPU/RAM |
| N    | MVP       | Workflow | Check the permission of your workflows, the permission must be the same as defined in the stellai-template (resources/workflows.yml) |
| N    | MVP       | Workflow | Make the request to have access to the stage environment |
| N    | MVP       | Workflow | Make your workflows work in the stage environment with the target "dev" of the stellAI template |
| N    | MVP       | Data     | Create a delta table for your training dataset and your test dataset and update it every time you make a new training |
| N    | MVP       | Data     | Put all of your predictions in a delta table and append the new ones in this table. It must have the predictions, the features, the version of the model and the timestamp of the predictions. Use a run mlflow for inference (log input, delta table version, artifact depending of your project) |
| N    | MVP       | Model    | Log your model in the unity catalog |
| N    | MVP       | Data     | Log the training dataset and the testing dataset with your model (mlflow.log_input()) |
| N    | MVP       | Model    | Define the strategy for choosing the right model in the inference workflow (e.g. with a tag @production) and put that in place. |
| N    | MVP       | Code     | Check that the mlflow experiment name corresponds to a /workspace/<business-domain><my-project> |
| N    | MVP       | Code     | Document your Dataflow, from the train to the predictions (which data source, what are the orchestrated dataflow, etc) |
| N    | MVP       | Code     | Meeting with RUN team for KT |
| N    | MVP       | CICD     | Configure the CICD and airflow DAG. Orchestrate works (inference at least) |
| N    | MVP       | CICD     | Add unit tests in your code project |
| N    | MVP       | CICD     | Add the 'int' target to configure the integration tests |
| N    | MVP       | Code     | Create your project repository with the stellai template |
| N    | MVP       | Code     | Put all of your dependencies in the setup.py. Make the difference between the dependencies that are installed in databricks and the other one that you can install locally |
| N    | MVP       | Monitoring | Create monitoring workflow with simple dashboard |
| N    | Indus       | Monitoring | Update monitoring workflow with custom KPI + giskard scan |
| N    | Indus       | Monitoring | Adapt monitoring strategy tags (@production) |
| N    | Indus       | Monitoring | Increase the MVP perimeter (scale cluster, adapt workflow) |
