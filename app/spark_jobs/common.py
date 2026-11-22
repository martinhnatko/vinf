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

    #in local mode the driver and all workers share one Java process,
    #the default 1 GB was not enough for the whole Wikipedia dump
    builder = builder.config("spark.driver.memory", "8g")

    #Spark parts talk to each other over the network, even on one computer,
    #use localhost instead of the Wi-Fi address, which can drop the connection
    builder = builder.config("spark.driver.host", "127.0.0.1")
    builder = builder.config("spark.driver.bindAddress", "127.0.0.1")
    spark = builder.getOrCreate()

    #show warnings and errors instead of detailed Spark logs
    spark.sparkContext.setLogLevel("WARN")
    return spark


def save_json(data, path):
    #save small statistics so they can be used in documentation
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as file:
        json.dump(data, file, ensure_ascii=False, indent=2)
