from pathlib import Path #find dump files
from pyspark.sql import functions #select and filter columns

from common import save_json #save statistics
from wiki_regex import FILM_PATTERN, extract_wiki_movies #our REGEX extraction


#read only the XML fields needed from Wikipedia pages
WIKI_SCHEMA = """
    title string,
    ns int,
    id bigint,
    redirect struct<_title: string>,
    revision struct<
        id: bigint,
        text: struct<_VALUE: string>
    >
"""


#keep only the Wikipedia fields needed for enrichment and matching
WIKI_MOVIE_SCHEMA = """
    wiki_page_id bigint,
    wiki_title string,
    wiki_year int,
    plot string,
    budget bigint,
    box_office bigint,
    wiki_runtime_minutes int,
    wiki_directors array<string>,
    wiki_actors array<string>,
    wiki_screenwriters array<string>,
    wiki_producers array<string>,
    wiki_production_companies array<string>
"""


def find_dump_files(app_dir, config, wiki_file):
    #one selected file, for example a quick demo on the first part
    if wiki_file:
        return [Path(wiki_file).resolve()]

    #otherwise every downloaded .bz2 part of the dump
    dump_dir = app_dir / config["wiki_dump_dir"]
    files = sorted(dump_dir.glob("*.bz2"))
    if not files:
        raise SystemExit(f"No .bz2 files found in {dump_dir}")
    return files


def read_wiki_pages(spark, files):
    #Spark reads .bz2 files directly, one file is one input partition
    paths = []
    for path in files:
        paths.append(str(path))

    #one row is one complete <page> element, even when it spans many lines
    reader = spark.read.format("xml")
    reader = reader.option("rowTag", "page")
    reader = reader.option("mode", "FAILFAST")
    reader = reader.schema(WIKI_SCHEMA)
    pages = reader.load(paths)
    return pages


def file_statistics(files):
    total_bytes = 0
    for path in files:
        total_bytes += path.stat().st_size

    return {
        "dump_file_count": len(files),
        "compressed_bytes": total_bytes
    }


def check_wiki(spark, app_dir, config, wiki_file):
    output_path = app_dir / "data/spark/wiki_check.json"
    files = find_dump_files(app_dir, config, wiki_file)
    pages = read_wiki_pages(spark, files)

    #show how Spark represents the nested XML fields
    pages.printSchema()
    partition_count = pages.rdd.getNumPartitions()
    print(f"[WIKI FILES] {len(files)}")
    print(f"[WIKI PARTITIONS] {partition_count}")

    #cache only small metadata fields, without the full wikitext
    metadata = pages.select("id", "title", "ns", "redirect")
    metadata = metadata.cache()

    #count all page records and main-namespace pages without redirects
    page_count = metadata.count()
    articles = metadata.filter("ns = 0 AND redirect IS NULL")
    article_count = articles.count()
    print(f"[WIKI PAGES] {page_count}")
    print(f"[WIKI ARTICLES] {article_count}")

    #the page ID is id; revision.id identifies an edit, not a page
    preview = pages.filter("ns = 0 AND redirect IS NULL")

    #Spark stores the content of text elements with attributes in _VALUE
    wikitext = functions.substring("revision.text._VALUE", 1, 1000)
    wikitext = wikitext.alias("wikitext_sample")
    preview = preview.select("id", "title", wikitext)

    #collect only three short samples, never the entire dump
    preview = preview.limit(3)
    rows = preview.collect()
    samples = []
    for row in rows:
        samples.append(row.asDict())

    result = file_statistics(files)
    result["partition_count"] = partition_count
    result["page_count"] = page_count
    result["article_count"] = article_count
    result["samples"] = samples
    save_json(result, output_path)

    print(f"[DONE] Wikipedia check -> {output_path}")

    #release the cached metadata when the check is finished
    metadata.unpersist()


def extract_wiki(spark, app_dir, config, wiki_file):
    output_path = app_dir / "data/spark/wiki_movies"
    stats_path = app_dir / "data/spark/wiki_stats.json"
    files = find_dump_files(app_dir, config, wiki_file)
    print(f"[WIKI FILES] {len(files)}")

    #make the REGEX functions available to Spark workers
    context = spark.sparkContext
    context.addPyFile(str(app_dir / "spark_jobs/wiki_regex.py"))

    #keep main-namespace articles without redirects
    pages = read_wiki_pages(spark, files)
    articles = pages.filter("ns = 0 AND redirect IS NULL")
    page_id = functions.col("id").alias("wiki_page_id")
    title = functions.col("title").alias("wiki_title")
    text = functions.col("revision.text._VALUE").alias("wikitext")
    articles = articles.select(page_id, title, text)

    #filter film articles inside Spark before sending text to Python
    lower_text = functions.lower("wikitext")
    has_film_infobox = lower_text.rlike(FILM_PATTERN)
    film_pages = articles.filter(has_film_infobox)

    #spread the filtered articles across workers before Python extraction
    film_pages = film_pages.repartition(context.defaultParallelism)
    records = film_pages.rdd.mapPartitions(extract_wiki_movies)
    movies = spark.createDataFrame(records, schema=WIKI_MOVIE_SCHEMA)

    #cache the extracted fields for counting, saving and previewing
    movies = movies.cache()
    count = movies.count()
    print(f"[WIKI FILMS] {count}")

    #one Wikipedia page must not appear twice, even across dump parts
    page_ids = movies.select("wiki_page_id").distinct()
    unique_count = page_ids.count()
    print(f"[UNIQUE PAGE IDS] {unique_count}")

    stats = file_statistics(files)
    stats["film_count"] = count
    stats["unique_page_id_count"] = unique_count

    #count how many films have each extracted attribute
    fields = ["plot", "budget", "box_office", "wiki_year", "wiki_runtime_minutes"]
    list_fields = ["wiki_directors", "wiki_actors", "wiki_screenwriters",
                   "wiki_producers", "wiki_production_companies"]
    for field in fields + list_fields:
        #a list counts only when it has at least one name
        if field in list_fields:
            has_value = functions.size(field) > 0
        else:
            has_value = functions.col(field).isNotNull()
        with_value = movies.filter(has_value)
        value_count = with_value.count()
        stats["with_" + field] = value_count
        print(f"[WIKI FIELD] {field}: {value_count}")

    #save the extracted films as a separate Parquet dataset
    writer = movies.write.mode("overwrite")
    writer.parquet(str(output_path))
    save_json(stats, stats_path)

    #show a small, repeatable sample ordered by page ID
    preview = movies.orderBy("wiki_page_id")
    preview = preview.select("wiki_title", "wiki_year", "budget", "box_office")
    preview.show(5, truncate=False)
    print(f"[DONE] {count} Wikipedia films -> {output_path}")

    #release the cached movie records
    movies.unpersist()
