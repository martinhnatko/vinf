import json #print statistics

from pyspark.sql import functions #normalize titles and count records

from common import save_json #save statistics


def normalize_title(title):
    #use the same case, punctuation variants and whitespace on both sides
    title = functions.lower(title)
    title = functions.regexp_replace(title, "[‘’]", "'")
    title = functions.regexp_replace(title, "[–—]", "-")
    title = functions.regexp_replace(title, r"\s+", " ")
    title = functions.trim(title)
    return title


def join_movies(spark, app_dir):
    directory = app_dir / "data/spark"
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

    #count matched films that also received a Wikipedia plot
    with_plot = matched.filter("plot IS NOT NULL")
    with_plot_count = with_plot.count()

    #report ambiguous keys even when the current wiki data has no candidate
    ambiguous = key_counts.filter("rt_candidates > 1 OR wiki_candidates > 1")
    ambiguous_count = ambiguous.count()

    stats = {
        "rt_movie_count": rt_count,
        "wiki_movie_count": wiki_count,
        "output_movie_count": output_count,
        "matched_rt_count": matched_count,
        "unique_wiki_page_count": unique_page_count,
        "matched_with_plot_count": with_plot_count,
        "unmatched_rt_count": unmatched_count,
        "ambiguous_key_count": ambiguous_count
    }

    #save enriched records and statistics in separate files
    writer = enriched.write.mode("overwrite")
    writer.parquet(str(output_path))
    save_json(stats, stats_path)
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
