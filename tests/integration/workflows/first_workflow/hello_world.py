"""This is an example of the Mock of the Empty task
"""
from loguru import logger
from COMPONENTDESIGN_NOVA_APP.workflows.first_workflow.hello_world import EmptyTask


class MockEmptyTask(EmptyTask):

    def __init__(self):
        EmptyTask.__init__(self)

    def launch(self):
        logger.info("Launching Mock Empty task")

        super().launch()

        logger.info(f"Look at this integration test param: {self.conf['my_integration_test_param']}")
        logger.info("Launching Mock Empty task")

if __name__ == '__main__':
    task = MockEmptyTask()
    task.launch()