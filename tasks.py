"""This python file is only used for the invoke tasks and should not be used
for any other purpose
"""
from typing import Optional

from invoke import task

PROJECT_SLUG = "COMPONENTDESIGN_NOVA_APP"

import platform

###################
# Utility function
def check_system():
    """Check the system and return the OS name."""
    system = platform.system()
    if system == "Linux":
        return "Linux"
    elif system == "Windows":
        return "Windows"
    else:
        return "Unknown"

###################
# Dependencies task
@task
def setup_install_env(c):
    """Pip: Install your own packages and all the requirements, extras=[local, test]
    """
    c.run("pip install -e .[local,test]")

@task
def poetry_install_env(c):
    """Poetry: install env with poetry
    """
    c.run("poetry install")

@task
def poetry_add_package(c, package_name: str, group: Optional[str] = None):
    """Poetry: install env with poetry
    """
    if group:
        c.run(f"poetry add {package_name} --group {group}")
    else:
        c.run(f"poetry add {package_name}")

@task
def poetry_export_requirements_txt(c):
    """Poetry: export dependencies in the requirements.txt file
    """
    c.run(f"poetry export -f requirements.txt --output requirements.txt --without-hashes")

@task(pre=[poetry_export_requirements_txt])
def poetry_export_requirements_yml(c):
    """Poetry: export dependencies in the env.yaml file
    """
    commands = """
    #!/bin/bash

    # Define input and output files
    REQUIREMENTS_FILE="requirements.txt"
    ENV_FILE="env.yml"

    # Start writing to the env.yml file
    echo 'client: "1"' > $ENV_FILE
    echo 'baseEnvironment: ""' >> $ENV_FILE
    echo "dependencies:" >> $ENV_FILE

    # Read the requirements.txt file and append each line to the env.yml file
    while IFS= read -r line
    do
    # Skip empty lines and comments
    if [[ ! -z "$line" && ! "$line" =~ ^# ]]; then
        echo "    - $line" >> $ENV_FILE
    fi
    done < "$REQUIREMENTS_FILE"

    echo "env.yml file has been created successfully."
    """
    c.run(commands)

###################
# Databricks tasks
@task
def dab_configure(c):
    """Databricks: Configure Databricks CLI with a token
    """
    print("Pepare your dtabricks token and the Databricks hostname")
    c.run(f"databricks configure --profile DEFAULT --token")

@task
def dab_validate(c, target: Optional[str] = None):
    """Databricks: Validate your Asset Bundle, for further details: databricks bundle validate --help
    """
    if target:
        c.run(f"databricks bundle validate --target {target}")
    else:
        c.run(f"databricks bundle validate")

@task
def dab_deploy(c, target: Optional[str] = None, compute_id: Optional[str] = None):
    """Databricks: Deploy your Asset Bundle, for further details: databricks bundle deploy --help
    """
    if target:
        c.run(f"databricks bundle deploy --target {target}")
    else:
        if compute_id:
            c.run(f"databricks bundle deploy --compute-id {compute_id}")
        else:
            c.run(f"databricks bundle deploy")

@task
def dab_run(c, workflow: str, target: Optional[str] = None):
    """Databricks: Run a deployed workflow, for further details: databricks bundle run --help
    """
    if target:
        c.run(f"databricks bundle run {workflow} --target {target}")
    else:
        c.run(f"databricks bundle run {workflow}")

##################
# Code clean tasks
@task
def lint(c):
    """Flake8: check if your code is PEP8 compliant
    """
    c.run(f"flake8 src/{PROJECT_SLUG}/")
    c.run("flake8 tests/")

@task
def mypy(c):
    """MyPy: check if your code is well python typed
    """
    c.run(f"mypy --disallow-untyped-defs src/{PROJECT_SLUG}/")
    c.run("mypy --disallow-untyped-defs tests/")

@task
def isort(c):
    """Isort: sort your python imports (native/3rd party/your own)
    """
    c.run(f"isort .")

###################
# Tests task
@task
def test(c):
    """Pytest: Run all tests locally and check the coverage
    """
    c.run(f'PYTHONWARNINGS="ignore::DeprecationWarning:pyspark" pytest . --cov=src --cov-config=.coveragerc')

@task
def pre_commit(c):
    """Pre-commit: Run pre-commit checks on all files
    """
    c.run(f"pre-commit run --all-files")

###################
# Documentation
@task
def doc_serve(c):
    """Mkdoc: Serve the documentation locally
    """
    c.run("mkdocs serve")

@task
def doc_build(c):
    """Mkdocs: Build the documentation and deploy it to the gh-pages branch
    """
    c.run("mkdocs build")
    c.run("mkdocs gh-deploy")

###################
# StellAI Template
@task
def stellai_version(c):
    """Cruft: Check if the repository is up to date with the latest version of the StellAI template
    """
    c.run("cruft check")

@task
def stellai_update(c):
    """Cruft: Update your repository with the latest version of the StellAI template
    """
    c.run("cruft update")


################
# Cleaning tasks
@task
def clean_build(c):
    """Rm: Remove all unecessary build files
    """
    system = check_system()
    if system == "Linux":
        c.run("rm -fr build/")
        c.run("rm -fr dist/")
        c.run("rm -fr .eggs/")
        c.run("find . -name '*.egg-info' -exec rm -fr {} +")
        c.run("find . -name '*.egg' -exec rm -f {} +")
        print("Clean build files done !")
    elif system == "Windows":
        try:
            c.run("rmdir /S /Q build")
        except:
            pass
        try:
            c.run("rmdir /S /Q dist")
        except:
            pass
        try:
            c.run("rmdir /S /Q .eggs")
        except:
            pass
        c.run('for /r %i in (*.egg-info) do rmdir /S /Q "%i"')
        c.run('for /r %i in (*.egg) do del "%i"')
        print("Clean build files done!")
    else:
        print("Unknown system detected, please remove the build files manually")

@task
def clean_pyc(c):
    """Rm: Remove all unecessary python cache files
    """
    system = check_system()
    if system == "Linux":
        c.run("find . -name '*.pyc' -exec rm -f {} +")
        c.run("find . -name '*.pyo' -exec rm -f {} +")
        c.run("find . -name '*~' -exec rm -f {} +")
        c.run("find . -name '__pycache__' -exec rm -fr {} +")
    elif system == "Windows":
        c.run('for /r %i in (*.pyc) do del "%i"')
        c.run('for /r %i in (*.pyo) do del "%i"')
        c.run('for /r %i in (*~) do del "%i"')
        c.run('for /r %i in (__pycache__) do rmdir /S /Q "%i"')
    else:
        print("Unknown system detected, please remove the python cache files manually")
    print("Clean python cache files done !")

@task
def clean_test(c):
    """Rm: Remove all unecessary tests files
    """
    system = check_system()
    if system == "Linux":
        c.run("rm -fr .tox/")
        c.run("rm -f .coverage")
        c.run("rm -fr htmlcov/")
        c.run("rm -fr .pytest_cache")
    elif system == "Windows":
        try:
            c.run("rmdir /S /Q .tox")
        except:
            pass
        try:
            c.run("del .coverage")
        except:
            pass
        try:
            c.run("rmdir /S /Q htmlcov")
        except:
            pass
        try:
            c.run("rmdir /S /Q .pytest_cache")
        except:
            pass
    else:
        print("Unknown system detected, please remove the tests files manually")

    print("Clean tests files done !")

@task
def clean_mypy(c):
    """Rm: Remove all unecessary mypy cache files
    """
    system = check_system()
    if system == "Linux":
        c.run("rm -fr .mypy_cache")
    elif system == "Windows":
        try:
            c.run("rmdir /S /Q .mypy_cache")
        except:
            pass
    else:
        print("Unknown system detected, please remove the mypy cache files manually")
    print("Clean mypy cache files done !")

@task(pre=[clean_build, clean_pyc, clean_test, clean_mypy])
def clean(c):
    """Rm: Run all clean tasks
    """
    pass
