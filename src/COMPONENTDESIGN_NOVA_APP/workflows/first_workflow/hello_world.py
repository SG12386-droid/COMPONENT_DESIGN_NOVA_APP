from loguru import logger
from COMPONENTDESIGN_NOVA_APP.common import Task
from COMPONENTDESIGN_NOVA_APP.data import DeltaTableUtils


class EmptyTask(Task):
    def __init__(self, conf_file=None):
        Task.__init__(self, conf_file=conf_file)
        self._delta_table_utils = DeltaTableUtils(
            spark=self.spark,
            catalog_name=self.conf["catalog"],
            schema_name=self.conf["schema"],
            role=self.conf["role"]
        )

    def _your_function(self):
        logger.info("hello world")

        logger.info(f"""
            This is the catalog of the project : {self.conf["catalog"]}
        """)
        logger.info(f"""
            This is the schema of the project : {self.conf["schema"]}
        """)
        logger.info(f"""
            This is the role of the project : {self.conf["role"]}
        """)

        logger.info(self.conf["GLOBAL_PARAMETER"])
        logger.info(self.conf["task_parameter"])

    def launch(self):
        logger.info("Launching Empty task")
        self._your_function()
        logger.info("Empty task finished!")


# if you're using spark_python_task, you'll need the __main__ block to start the code execution
if __name__ == '__main__':
    task = EmptyTask()
    task.launch()
