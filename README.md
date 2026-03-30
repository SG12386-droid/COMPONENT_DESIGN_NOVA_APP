![domain](https://img.shields.io/badge/domain-ENG-377.svg?style=flat&logoColor=white)
[![python](https://img.shields.io/badge/Python-3.11-3776AB.svg?style=flat&logo=python&logoColor=white)](https://www.python.org)
![DBR](https://img.shields.io/badge/DBR-xx.xML-8A2BE2.svg?style=flat&logoColor=white)
![Databricks CLI](https://img.shields.io/badge/DatabricksCLI-v0.221.1-d31a1a.svg?style=flat&logoColor=white)

# COMPONENTDESIGN_NOVA_APP

This is an empty project genereted from stellai-template
-- *to be updated*

# Install python dependencies

```bash
pip install -e .[local,test]
```

It installs all of your dependencies located in your setup.py

# Invoke: Bash commands shortcuts

Invoke can only be used in the *bash* terminal. If you use a windows PC, use [Git Bash](https://gitforwindows.org) instead of Windows prompt

All of the most used command are stored in invoke task (*tasks.py*)

Once invoke is installed in your python env, you can call a task like this:

```bash
inv {TASK_NAME}
```

You can list all of the tasks available (take a look at *tasks.py*):

```bash
> inv --list
Available tasks:

  clean             Rm: Run all clean tasks
  clean-build       Rm: Remove all unecessary build files
  clean-mypy        Rm: Remove all unecessary mypy cache files
  clean-pyc         Rm: Remove all unecessary python cache files
  clean-test        Rm: Remove all unecessary tests files
  dab-configure     Databricks: Configure Databricks CLI with a token
  dab-deploy        Databricks: Deploy your Asset Bundle, for further details: databricks bundle deploy --help
  dab-run           Databricks: Run a deployed workflow, for further details: databricks bundle run --help
  dab-validate      Databricks: Validate your Asset Bundle, for further details: databricks bundle validate --help
  doc-build         Mkdocs: Build the documentation and deploy it to the gh-pages branch
  doc-serve         Mkdoc: Serve the documentation locally
  install-env-all   Pip: Install your own packages and all the requirements, extras=[local, test]
  isort             Isort: sort your python imports (native/3rd party/your own)
  lint              Flake8: check if your code is PEP8 compliant
  mypy              MyPy: check if your code is well python typed
  stellai-update    Cruft: Update your repository with the latest version of the StellAI template
  stellai-version   Cruft: Check if the repository is up to date with the latest version of the StellAI template
  test              Pytest: Run all tests locally and check the coverage
```

If you want to create your invoke task, take a look at the [doc](https://docs.pyinvoke.org/en/stable/getting-started.html#task-parameters)


# For documentation use the pre-populated MkDocs template

For full documentation visit [mkdocs.org](https://www.mkdocs.org).

## Commands

* `inv doc_serve` - Start the live-reloading docs server.
* `inv doc_build` - Build the documentation site and deploy it as github pages

Once the doc is deployed you can add in settings the link of the branch where the doc is deployed (gh-pages)

![image](docs/img/gh_mkdocs_link.png)

Then you can, add the link to the description of your project so everyone can clic on the link and have access to your repository documentation

