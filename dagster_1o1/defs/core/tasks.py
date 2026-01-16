import os
import random
import time

from loguru import logger

from dagster_1o1.config import TMP_DIR


class Task:
    def __init__(self, id: str, name: str, description: str):
        self.id = id
        self.name = name
        self.description = description
        self.wait_time = random.randint(5, 10)

        self.results_dir = TMP_DIR / "results"
        os.makedirs(self.results_dir, exist_ok=True)

    def __str__(self):
        return f"Task(id={self.id}, name={self.name}, description={self.description})"

    def __repr__(self):
        return self.__str__()

    def run(self):
        logger.info(f"Running task {self.name}...")
        time.sleep(self.wait_time)
        logger.info(f"Task {self.name} completed in {self.wait_time} seconds")
        with open(self.results_dir / f"{self.id}.txt", "w") as f:
            f.write(f"Task {self.name} completed in {self.wait_time} seconds")
        return True
