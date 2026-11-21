from pathlib import Path #paths of HTML files
from pyspark import SparkFiles #access config on workers
from pyspark.sql import functions #group duplicate records


#explicit types also work when a field is empty in every record
MOVIE_SCHEMA = """
    url string,
    title string,
    synopsis string,
    directors array<string>,
    actors array<string>,
    producers array<string>,
    screenwriters array<string>,
    genres array<string>,
    release_date_theaters string,
    release_date_streaming string,
    year int,
    runtime_minutes int,
    content_rating string,
    popcornmeter int,
    production_companies array<string>,
    original_language string,
    source_file string
"""


def extract_movies(paths):
    #this function runs on Spark workers, extractor.py was sent there by addPyFile
    from extractor import Extractor

    #find the config that Spark copied to this worker
    config_path = SparkFiles.get("config.json")
    extractor = Extractor(config_path)

    #read and extract one HTML file at a time within this partition
    for path in paths:
        html_path = Path(path)
        html = html_path.read_text(encoding="utf-8")
        movie = extractor.extract(html, path)

        #pass each movie back to Spark without building a list
        yield movie


def remove_duplicates(movies):
    #compare all movie fields except the source filename
    fields = []
    for name in movies.columns:
        if name != "source_file":
            fields.append(name)

    #Spark keeps rows that match this condition
    movies_with_url = movies.filter("url IS NOT NULL AND url != ''")

    #group identical movies and keep the smallest source filename
    groups = movies_with_url.groupBy(fields)
    source_filename = functions.min("source_file").alias("source_file")
    unique_movies = groups.agg(source_filename)

    #keep every row without a URL, as in the original extractor
    movies_without_url = movies.filter("url IS NULL OR url = ''")

    #combine both DataFrames by matching column names
    result = unique_movies.unionByName(movies_without_url)
    return result


def check_movies(spark, app_dir, config):
    #read each JSONL line from the first part of the project as one row
    input_path = app_dir / config["extracted_file"]
    movies = spark.read.json(str(input_path))

    #count starts the Spark job that reads the records
    count = movies.count()
    print(f"[COUNT] {count} movies")

    #select a few columns and show five records
    preview = movies.select("title", "year", "directors")
    preview.show(5, truncate=False)


def extract_rt(spark, app_dir, config):
    output_path = app_dir / "data/spark/rt_movies"

    #make the extractor code, this file and the config available to workers
    context = spark.sparkContext
    context.addPyFile(str(app_dir / "rotten_tomatoes/extractor.py"))
    context.addPyFile(str(Path(__file__).resolve()))
    context.addFile(str(app_dir / "config.json"))

    #list file paths without reading their HTML on the driver
    raw_directory = app_dir / config["raw_data_dir"]
    html_files = sorted(raw_directory.glob("*.html"))
    paths = []
    for path in html_files:
        paths.append(str(path))

    if not paths:
        raise SystemExit(f"No HTML files found in {raw_directory}")

    #split paths into RDD partitions that Spark can process in parallel
    partition_count = context.defaultParallelism
    files = context.parallelize(paths, partition_count)
    print(f"[PARTITIONS] {files.getNumPartitions()}")

    #extract HTML in each partition and create a DataFrame
    records = files.mapPartitions(extract_movies)
    extracted = spark.createDataFrame(records, schema=MOVIE_SCHEMA)

    #cache extracted records so later actions do not repeat HTML extraction
    extracted = extracted.cache()

    #count is a Spark action that starts the extraction
    before = extracted.count()
    print(f"[EXTRACTED] {before} records")

    #remove duplicates and cache the result for counting and saving
    movies = remove_duplicates(extracted)
    movies = movies.cache()
    after = movies.count()
    removed = before - after
    print(f"[DEDUPLICATED] Removed {removed} records")

    #find URLs that still belong to more than one different movie record
    movies_with_url = movies.filter("url IS NOT NULL AND url != ''")
    url_groups = movies_with_url.groupBy("url")
    url_counts = url_groups.count()
    conflicts = url_counts.filter("count > 1")
    conflict_count = conflicts.count()
    print(f"[CONFLICTS] {conflict_count} canonical URLs with different data")

    #save the DataFrame as Parquet files in a separate output directory
    writer = movies.write.mode("overwrite")
    writer.parquet(str(output_path))

    #show five movie records in the terminal
    preview = movies.select("title", "year", "directors")
    preview.show(5, truncate=False)
    print(f"[DONE] {after} records -> {output_path}")

    #release the cached DataFrames when processing is finished
    movies.unpersist()
    extracted.unpersist()
