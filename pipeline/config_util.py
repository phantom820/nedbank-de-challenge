import yaml

PIPELINE_CONFIG_PATH = "./config/pipeline_config.yaml"


def load_pipeline_config():
    with open(PIPELINE_CONFIG_PATH, "r") as file:
        config = yaml.safe_load(file)
    return config
