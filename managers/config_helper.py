import os
import re

import yaml
from dotenv import load_dotenv

from models.app_config import AppConfig

env_pattern = re.compile(r".*?\${(.*?)}.*?")

BASE_PATH = os.path.join(os.path.dirname(__file__), "../config")


def env_constructor(loader, node):
    value = loader.construct_scalar(node)
    for group in env_pattern.findall(value):
        env_value = os.environ.get(group)
        if not env_value:
            raise ValueError(f"Missing environment variable: {group}")
        value = value.replace(f"${{{group}}}", env_value)
    return value


yaml.add_implicit_resolver("!pathex", env_pattern, Loader=yaml.SafeLoader)
yaml.add_constructor("!pathex", env_constructor, Loader=yaml.SafeLoader)


class ConfigHelper:
    def __init__(self):
        self.deploy_env = "dev"
        self.load_environment()
        self.config: AppConfig = self.load_configuration()

    def __repr__(self):
        return f"<{self.__class__.__name__} deploy_env={self.deploy_env}>"

    def load_environment(self):
        load_dotenv()
        self.deploy_env = os.getenv("APP_ENV")

    def load_configuration(self) -> AppConfig:
        config_path = os.path.join(BASE_PATH, f"config.{self.deploy_env}.yml")
        with open(config_path) as f:
            config_data = yaml.safe_load(f)
        return AppConfig.model_validate(config_data)
