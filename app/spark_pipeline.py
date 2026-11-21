import argparse #choose the processing step
import json #load config
import re #extract film information from wikitext

from html import unescape #decode text such as &nbsp;
from pathlib import Path #paths relative to config.json
from pyspark import SparkFiles #access config on workers
from pyspark.sql import SparkSession #run Spark locally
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


#read only the XML fields needed for checking Wikipedia pages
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


#the template name must be followed by its first parameter
FILM_PATTERN = r"\{\{infobox film\s*\|"


#keep only the Wikipedia fields needed for enrichment and matching
WIKI_MOVIE_SCHEMA = """
    wiki_page_id bigint,
    wiki_title string,
    wiki_year int,
    wiki_year_source string,
    plot string,
    budget string,
    box_office string
"""


def remove_wiki_references(text):
    #remove comments, self-closing references and paired references
    text = re.sub(r"<!--.*?-->", "", text, flags=re.DOTALL)
    text = re.sub(r"<ref[^>]*/>", "", text, flags=re.IGNORECASE)
    text = re.sub(r"<ref[^>]*>.*?</ref>", "", text, flags=re.IGNORECASE | re.DOTALL)
    return text


def clean_wiki_text(text):
    if not text:
        return None

    text = remove_wiki_references(text)

    #keep the visible label from [[Page|label]] or [[Page]]
    links = re.findall(r"\[\[(.*?)\]\]", text)
    for link in links:
        parts = link.split("|")
        label = parts[-1]
        text = text.replace("[[" + link + "]]", label)

    #remove basic formatting and join whitespace
    text = text.replace("'''", "")
    text = text.replace("''", "")
    text = text.replace("{{nbsp}}", " ")
    text = re.sub(r"<[^>]+>", " ", text)
    text = unescape(text)
    text = " ".join(text.split())

    if not text:
        return None
    return text


def wiki_field(text, name):
    #spaces and tabs after = must not cross into the next line
    pattern = r"^\|[ \t]*" + name + r"[ \t]*=[ \t]*(.*)"
    match = re.search(pattern, text, flags=re.MULTILINE | re.IGNORECASE)
    if match:
        return match.group(1).strip()
    return None


def extract_wiki_movies(rows):
    for row in rows:
        #remove references and comments before looking for fields or headings
        text = remove_wiki_references(row.wikitext)

        #look for infobox parameters before the first article section
        infobox = re.search(FILM_PATTERN, text, flags=re.IGNORECASE)
        if not infobox:
            continue
        lead = text[infobox.start():]
        lead = lead.split("\n==", 1)[0]

        #keep financial values as text, without converting currencies
        budget = wiki_field(lead, "budget")
        budget = clean_wiki_text(budget)
        box_office = wiki_field(lead, "gross")
        box_office = clean_wiki_text(box_office)

        #prefer a year in the title, for example Titanic (1997 film)
        year = None
        year_source = None
        title_year = re.search(r"\((\d{4}) .*film\)$", row.wiki_title)
        if title_year:
            year = int(title_year.group(1))
            year_source = "title"
        else:
            #otherwise use the first four-digit year in the released line
            released = wiki_field(lead, "released")
            if released:
                release_year = re.search(r"\b\d{4}\b", released)
                if release_year:
                    year = int(release_year.group())
                    year_source = "released"

        #find a supported plot heading
        plot = None
        heading = re.search(
            r"^== *(Plot|Plot summary|Synopsis) *==", text,
            flags=re.MULTILINE | re.IGNORECASE
        )
        if heading:
            section = text[heading.end():]

            #stop at the next level-two heading, keeping level-three subsections
            next_heading = re.search(r"^==[^=]", section, flags=re.MULTILINE)
            if next_heading:
                section = section[:next_heading.start()]
            plot = clean_wiki_text(section)

        yield {
            "wiki_page_id": row.wiki_page_id,
            "wiki_title": row.wiki_title,
            "wiki_year": year,
            "wiki_year_source": year_source,
            "plot": plot,
            "budget": budget,
            "box_office": box_office
        }


def extract_movies(paths):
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


def extract_rt(spark, config_path, config):
    directory = config_path.parent
    output_path = directory / "data/spark/rt_movies"

    #make the extractor code and config available to Spark workers
    context = spark.sparkContext
    context.addPyFile(str(directory / "extractor.py"))
    context.addFile(str(config_path))

    #list file paths without reading their HTML on the driver
    raw_directory = directory / config["raw_data_dir"]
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


def check_wiki(spark, config_path, config):
    directory = config_path.parent
    input_path = directory / config["wiki_dump_file"]
    output_path = directory / "data/spark/wiki_check.json"

    #read complete page elements, even when they span many XML lines
    reader = spark.read.format("xml")
    reader = reader.option("rowTag", "page")
    reader = reader.option("mode", "FAILFAST")
    reader = reader.schema(WIKI_SCHEMA)
    pages = reader.load(str(input_path))

    #show how Spark represents the nested XML fields
    pages.printSchema()

    #one multiline XML file is read by one Spark partition
    partition_count = pages.rdd.getNumPartitions()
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

    #save the counts and samples so they can be used in documentation
    result = {
        "dump_file": input_path.name,
        "xml_bytes": input_path.stat().st_size,
        "partition_count": partition_count,
        "page_count": page_count,
        "article_count": article_count,
        "samples": samples
    }
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8") as file:
        json.dump(result, file, ensure_ascii=False, indent=2)

    print(json.dumps(samples, ensure_ascii=False, indent=2))
    print(f"[DONE] Wikipedia check -> {output_path}")

    #release the cached metadata when the check is finished
    metadata.unpersist()


def extract_wiki(spark, config_path, config):
    directory = config_path.parent
    input_path = directory / config["wiki_dump_file"]
    output_path = directory / "data/spark/wiki_movies"
    stats_path = directory / "data/spark/wiki_stats.json"

    #make the REGEX helper functions available to Spark workers
    context = spark.sparkContext
    context.addPyFile(str(directory / "spark_pipeline.py"))

    #read complete Wikipedia pages with the existing XML schema
    reader = spark.read.format("xml")
    reader = reader.option("rowTag", "page")
    reader = reader.option("mode", "FAILFAST")
    reader = reader.schema(WIKI_SCHEMA)
    pages = reader.load(str(input_path))

    #keep main-namespace articles without redirects
    articles = pages.filter("ns = 0 AND redirect IS NULL")
    page_id = functions.col("id").alias("wiki_page_id")
    title = functions.col("title").alias("wiki_title")
    text = functions.col("revision.text._VALUE").alias("wikitext")
    articles = articles.select(page_id, title, text)

    #filter film articles using our own simple REGEX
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

    #count how many films have each extracted attribute
    stats = {
        "dump_file": input_path.name,
        "film_count": count
    }
    for field in ["plot", "budget", "box_office", "wiki_year"]:
        has_value = functions.col(field).isNotNull()
        with_value = movies.filter(has_value)
        value_count = with_value.count()
        stats["with_" + field] = value_count
        print(f"[WIKI FIELD] {field}: {value_count}")

    #save the extracted films as a separate Parquet dataset
    writer = movies.write.mode("overwrite")
    writer.parquet(str(output_path))
    with stats_path.open("w", encoding="utf-8") as file:
        json.dump(stats, file, ensure_ascii=False, indent=2)

    #show a small, repeatable sample ordered by page ID
    preview = movies.orderBy("wiki_page_id")
    preview = preview.select("wiki_title", "wiki_year", "budget", "box_office")
    preview.show(5, truncate=False)
    print(f"[DONE] {count} Wikipedia films -> {output_path}")

    #release the cached movie records
    movies.unpersist()


def normalize_title(title):
    #use the same case, punctuation variants and whitespace on both sides
    title = functions.lower(title)
    title = functions.regexp_replace(title, "[‘’]", "'")
    title = functions.regexp_replace(title, "[–—]", "-")
    title = functions.regexp_replace(title, r"\s+", " ")
    title = functions.trim(title)
    return title


def join_movies(spark, config_path):
    directory = config_path.parent / "data/spark"
    output_path = directory / "enriched_movies"
    stats_path = directory / "join_stats.json"

    #read the existing Parquet datasets without repeating extraction
    rt = spark.read.parquet(str(directory / "rt_movies"))
    wiki = spark.read.parquet(str(directory / "wiki_movies"))
    rt_count = rt.count()
    wiki_count = wiki.count()

    #add matching columns while keeping the original RT fields unchanged
    rt_title = normalize_title(functions.col("title"))
    rt = rt.withColumn("match_title", rt_title)
    rt = rt.withColumn("match_year", functions.col("year"))

    #remove only recognized film suffixes from normalized Wikipedia titles
    wiki_title = normalize_title(functions.col("wiki_title"))
    wiki_title = functions.regexp_replace(wiki_title, r" \(\d{4} .*film\)$", "")
    wiki_title = functions.regexp_replace(wiki_title, r" \(film\)$", "")
    wiki = wiki.withColumn("match_title", wiki_title)
    wiki = wiki.withColumn("match_year", functions.col("wiki_year"))

    #a missing title or year is not enough for automatic matching
    keys = ["match_title", "match_year"]
    valid_rt = rt.filter("match_title != '' AND match_year IS NOT NULL")
    valid_wiki = wiki.filter("match_title != '' AND match_year IS NOT NULL")
    valid_wiki = valid_wiki.filter("wiki_page_id IS NOT NULL")

    #count records for each title and year on both sides
    rt_groups = valid_rt.groupBy(keys)
    rt_counts = rt_groups.count()
    rt_counts = rt_counts.withColumnRenamed("count", "rt_candidates")

    wiki_groups = valid_wiki.groupBy(keys)
    wiki_counts = wiki_groups.count()
    wiki_counts = wiki_counts.withColumnRenamed("count", "wiki_candidates")

    #allow only keys with exactly one RT record and one Wikipedia record
    key_counts = rt_counts.join(wiki_counts, keys, "left")
    unique_keys = key_counts.filter("rt_candidates = 1 AND wiki_candidates = 1")
    unique_keys = unique_keys.select(keys)
    wiki_matches = valid_wiki.join(unique_keys, keys, "inner")
    wiki_matches = wiki_matches.select(
        "match_title", "match_year", "wiki_page_id", "wiki_title",
        "plot", "budget", "box_office"
    )

    #LEFT JOIN keeps every RT record, including missing and ambiguous keys
    enriched = rt.join(wiki_matches, keys, "left")
    enriched = enriched.drop("match_title", "match_year")
    enriched = enriched.cache()
    output_count = enriched.count()
    if output_count != rt_count:
        raise ValueError("LEFT JOIN changed the number of RT records")

    #count matched RT records and distinct Wikipedia page IDs separately
    matched = enriched.filter("wiki_page_id IS NOT NULL")
    matched_count = matched.count()
    page_ids = matched.select("wiki_page_id")
    unique_pages = page_ids.distinct()
    unique_page_count = unique_pages.count()
    unmatched_count = output_count - matched_count

    #report ambiguous keys even when the current wiki sample has no candidate
    ambiguous = key_counts.filter("rt_candidates > 1 OR wiki_candidates > 1")
    ambiguous_count = ambiguous.count()

    stats = {
        "rt_movie_count": rt_count,
        "wiki_movie_count": wiki_count,
        "output_movie_count": output_count,
        "matched_rt_count": matched_count,
        "unique_wiki_page_count": unique_page_count,
        "unmatched_rt_count": unmatched_count,
        "ambiguous_key_count": ambiguous_count
    }

    #save enriched records and statistics in separate files
    writer = enriched.write.mode("overwrite")
    writer.parquet(str(output_path))
    with stats_path.open("w", encoding="utf-8") as file:
        json.dump(stats, file, ensure_ascii=False, indent=2)
    print(json.dumps(stats, indent=2))

    #show real matches with the original titles, year and Wikipedia page ID
    print("[MATCHED EXAMPLES]")
    preview = matched.orderBy("title", "year", "url")
    preview = preview.select("title", "year", "wiki_title", "wiki_page_id")
    preview.show(5, truncate=False)

    #show original RT records for three ambiguous title and year combinations
    print("[AMBIGUOUS EXAMPLES]")
    problem_keys = ambiguous.orderBy(keys)
    problem_keys = problem_keys.limit(3)
    problems = rt.join(problem_keys, keys, "inner")
    problems = problems.orderBy("match_title", "year", "url")
    problems = problems.select(
        "title", "year", "url", "rt_candidates", "wiki_candidates"
    )
    problems.show(10, truncate=False)

    #release the cached result after saving and previewing
    enriched.unpersist()
    print(f"[DONE] {output_count} enriched RT records -> {output_path}")


def export_for_lucene(spark, config_path):
    directory = config_path.parent / "data/spark"
    input_path = directory / "enriched_movies"
    output_path = directory / "lucene_input"

    #export one JSON object per line so the PyLucene container needs no Spark
    movies = spark.read.parquet(str(input_path))
    writer = movies.write.mode("overwrite")
    writer.json(str(output_path))
    print(f"[DONE] Lucene input -> {output_path}")


def main():
    #choose the processing step
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "step", choices=["check", "rt", "wiki", "wiki-movies", "join", "lucene-export"],
        nargs="?", default="check"
    )
    args = parser.parse_args()

    #read paths from the existing config
    config_path = Path(__file__).with_name("config.json")
    with config_path.open(encoding="utf-8") as file:
        config = json.load(file)

    input_path = config_path.parent / config["extracted_file"]

    #start a local Spark session using all available CPU cores
    builder = SparkSession.builder
    builder = builder.master("local[*]")
    builder = builder.appName("VINF")
    spark = builder.getOrCreate()

    #show warnings and errors instead of detailed Spark logs
    spark.sparkContext.setLogLevel("WARN")

    try:
        if args.step == "rt":
            extract_rt(spark, config_path, config)
        elif args.step == "wiki":
            check_wiki(spark, config_path, config)
        elif args.step == "wiki-movies":
            extract_wiki(spark, config_path, config)
        elif args.step == "join":
            join_movies(spark, config_path)
        elif args.step == "lucene-export":
            export_for_lucene(spark, config_path)
        else:
            #read each JSONL line as one DataFrame row
            movies = spark.read.json(str(input_path))

            #count starts the Spark job that reads the records
            count = movies.count()
            print(f"[COUNT] {count} movies")

            #select a few columns and show five records
            preview = movies.select("title", "year", "directors")
            preview.show(5, truncate=False)
    finally:
        #stop Spark and release its resources, even if processing fails
        spark.stop()


if __name__ == "__main__":
    main()
