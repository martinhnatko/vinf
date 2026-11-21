import json #load config

from pathlib import Path #paths relative to config.json
from pyspark.sql import SparkSession #run Spark locally


#app/ is one folder above this script
APP_DIR = Path(__file__).resolve().parent.parent
CONFIG_PATH = APP_DIR / "config.json"

#all Spark outputs are saved in one folder
SPARK_DATA_DIR = APP_DIR / "data/spark"


def read_config():
    with CONFIG_PATH.open(encoding="utf-8") as file:
        config = json.load(file)
    return config


def start_spark():
    #start a local Spark session using all available CPU cores
    builder = SparkSession.builder
    builder = builder.master("local[*]")
    builder = builder.appName("VINF")
    spark = builder.getOrCreate()

    #show warnings and errors instead of detailed Spark logs
    spark.sparkContext.setLogLevel("WARN")
    return spark


def save_json(data, path):
    #save small statistics so they can be used in documentation
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as file:
        json.dump(data, file, ensure_ascii=False, indent=2)
