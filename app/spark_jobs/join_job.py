import json #print statistics

from pyspark.sql import functions #normalize titles and count records

from common import save_json #save statistics


#fields with a list of names both in RT and on Wikipedia (there with the prefix wiki_)
LIST_FIELDS = ["directors", "actors", "screenwriters", "producers", "production_companies"]


def normalize_title(title):
    #use the same case, punctuation variants and whitespace on both sides
    title = functions.lower(title)
    title = functions.regexp_replace(title, "[‘’]", "'")
    title = functions.regexp_replace(title, "[–—]", "-")
    title = functions.regexp_replace(title, r"\s+", " ")
    title = functions.trim(title)
    return title


def remove_film_suffix(title):
    #"Batman (1989 film)" -> "Batman", "Interstellar (film)" -> "Interstellar"
    title = functions.regexp_replace(title, r" \(\d{4} .*film\)$", "")
    title = functions.regexp_replace(title, r" \(film\)$", "")
    return title


def find_pairs(rt, wiki):
    #returns pairs: RT title and year -> one Wikipedia page ID
    keys = ["match_title", "match_year"]

    #a missing title or year is not enough for automatic matching
    valid_rt = rt.filter("match_title != '' AND match_year IS NOT NULL")
    valid_wiki = wiki.filter("match_title != '' AND match_year IS NOT NULL")
    valid_wiki = valid_wiki.filter("wiki_page_id IS NOT NULL")

    #count records for each title and year on both sides
    rt_counts = valid_rt.groupBy(keys).count()
    rt_counts = rt_counts.withColumnRenamed("count", "rt_candidates")
    wiki_counts = valid_wiki.groupBy(keys).count()
    wiki_counts = wiki_counts.withColumnRenamed("count", "wiki_candidates")
    key_counts = rt_counts.join(wiki_counts, keys, "left")

    #1. exact match: exactly one RT record and one Wikipedia record with the same title and year
    unique_keys = key_counts.filter("rt_candidates = 1 AND wiki_candidates = 1")
    unique_keys = unique_keys.select(keys)
    exact_pairs = valid_wiki.join(unique_keys, keys, "inner")
    exact_pairs = exact_pairs.select("match_title", "match_year", "wiki_page_id")
    exact_pairs = exact_pairs.withColumn("match_type", functions.lit("exact"))

    #2. near match: the same title, but the years differ by one
    #for example RT uses the US release and Wikipedia the festival premiere
    #only RT records with no Wikipedia record for their exact title and year
    rt_left = key_counts.filter("rt_candidates = 1 AND wiki_candidates IS NULL")
    rt_left = rt_left.select("match_title", functions.col("match_year").alias("rt_year"))

    #only Wikipedia pages with no RT record for their exact title and year
    wiki_left = valid_wiki.join(rt_counts, keys, "left_anti")
    wiki_left = wiki_left.select("match_title", "match_year", "wiki_page_id")

    #all pairs with the same title and a year difference of exactly one
    near_pairs = rt_left.join(wiki_left, "match_title", "inner")
    year_difference = functions.abs(functions.col("rt_year") - functions.col("match_year"))
    near_pairs = near_pairs.filter(year_difference == 1)

    #keep a pair only when the RT record and the Wikipedia page have no other candidate
    rt_pair_counts = near_pairs.groupBy("match_title", "rt_year").count()
    rt_pair_counts = rt_pair_counts.withColumnRenamed("count", "rt_pairs")
    wiki_pair_counts = near_pairs.groupBy("wiki_page_id").count()
    wiki_pair_counts = wiki_pair_counts.withColumnRenamed("count", "wiki_pairs")
    near_pairs = near_pairs.join(rt_pair_counts, ["match_title", "rt_year"], "inner")
    near_pairs = near_pairs.join(wiki_pair_counts, "wiki_page_id", "inner")
    near_pairs = near_pairs.filter("rt_pairs = 1 AND wiki_pairs = 1")

    #use the RT year, so the pair can be joined back to the RT record
    near_pairs = near_pairs.select(
        "match_title", functions.col("rt_year").alias("match_year"), "wiki_page_id"
    )
    near_pairs = near_pairs.withColumn("match_type", functions.lit("near_year"))

    #every RT key and every Wikipedia page appears at most once
    pairs = exact_pairs.unionByName(near_pairs)

    #keys with more candidates stay unmatched, they are only reported
    ambiguous = key_counts.filter("rt_candidates > 1 OR wiki_candidates > 1")
    return pairs, ambiguous


def join_movies(spark, app_dir):
    directory = app_dir / "data/spark"
    output_path = directory / "enriched_movies"
    stats_path = directory / "join_stats.json"
    keys = ["match_title", "match_year"]

    #read the existing Parquet datasets without repeating extraction
    rt = spark.read.parquet(str(directory / "rt_movies"))
    wiki = spark.read.parquet(str(directory / "wiki_movies"))
    rt_count = rt.count()
    wiki_count = wiki.count()

    #add matching columns while keeping the original RT fields unchanged
    rt = rt.withColumn("match_title", normalize_title(functions.col("title")))
    rt = rt.withColumn("match_year", functions.col("year"))
    rt = rt.withColumn("from_rt", functions.lit(True))

    wiki_title = normalize_title(functions.col("wiki_title"))
    wiki = wiki.withColumn("match_title", remove_film_suffix(wiki_title))
    wiki = wiki.withColumn("match_year", functions.col("wiki_year"))

    pairs, ambiguous = find_pairs(rt, wiki)
    pairs = pairs.cache()

    #every matched RT record gets the ID of its Wikipedia page, the others get NULL
    rt = rt.join(pairs, keys, "left")
    rt = rt.drop("match_title", "match_year")

    #FULL OUTER JOIN on the Wikipedia page ID keeps all RT and all Wikipedia films
    #NULL is never equal to anything, so unmatched records stay alone
    wiki = wiki.drop("match_title", "match_year")
    enriched = rt.join(wiki, "wiki_page_id", "full_outer")

    #films only on Wikipedia get the title and year from Wikipedia
    wiki_name = remove_film_suffix(functions.col("wiki_title"))
    enriched = enriched.withColumn("title", functions.coalesce("title", wiki_name))
    enriched = enriched.withColumn("year", functions.coalesce("year", "wiki_year"))

    #source says where the record comes from: both, rt or wiki
    has_rt = functions.col("from_rt").isNotNull()
    has_wiki = functions.col("wiki_title").isNotNull()
    source = functions.when(has_rt & has_wiki, "both")
    source = source.when(has_rt, "rt")
    source = source.otherwise("wiki")
    enriched = enriched.withColumn("source", source)
    enriched = enriched.drop("from_rt", "wiki_year")

    #lists: RT names + Wikipedia names, every name only once
    #a missing list becomes an empty list, so array_union always gets two lists
    empty_list = functions.array().cast("array<string>")
    for name in LIST_FIELDS:
        rt_names = functions.coalesce(functions.col(name), empty_list)
        wiki_names = functions.coalesce(functions.col("wiki_" + name), empty_list)
        all_names = functions.array_union(rt_names, wiki_names)

        #only for statistics: did Wikipedia add a name that RT did not have?
        added = functions.size(all_names) > functions.size(rt_names)
        enriched = enriched.withColumn("added_" + name, added)
        enriched = enriched.withColumn(name, all_names)
        enriched = enriched.drop("wiki_" + name)

    #runtime is one number: RT value first, Wikipedia only when RT has none
    added = functions.col("runtime_minutes").isNull() & functions.col("wiki_runtime_minutes").isNotNull()
    enriched = enriched.withColumn("added_runtime_minutes", added)
    runtime = functions.coalesce("runtime_minutes", "wiki_runtime_minutes")
    enriched = enriched.withColumn("runtime_minutes", runtime)
    enriched = enriched.drop("wiki_runtime_minutes")
    enriched = enriched.cache()

    #every pair joins two records into one, nothing may be duplicated or lost
    matched_count = pairs.count()
    output_count = enriched.count()
    if output_count != rt_count + wiki_count - matched_count:
        raise ValueError("FULL OUTER JOIN created duplicates or lost records")

    #count records by source and by the type of match
    both_count = enriched.filter("source = 'both'").count()
    rt_only_count = enriched.filter("source = 'rt'").count()
    wiki_only_count = enriched.filter("source = 'wiki'").count()
    near_count = enriched.filter("match_type = 'near_year'").count()
    both = enriched.filter("source = 'both'")
    with_plot_count = both.filter("plot IS NOT NULL").count()
    ambiguous_count = ambiguous.count()

    stats = {
        "rt_movie_count": rt_count,
        "wiki_movie_count": wiki_count,
        "output_movie_count": output_count,
        "matched_count": both_count,
        "matched_exact_year_count": both_count - near_count,
        "matched_near_year_count": near_count,
        "matched_with_plot_count": with_plot_count,
        "rt_only_count": rt_only_count,
        "wiki_only_count": wiki_only_count,
        "ambiguous_key_count": ambiguous_count
    }

    #how many films got new values from Wikipedia
    helper_columns = []
    for name in LIST_FIELDS + ["runtime_minutes"]:
        added_count = enriched.filter("added_" + name).count()
        stats["wiki_added_" + name + "_count"] = added_count
        helper_columns.append("added_" + name)

    #save enriched records without the helper columns, statistics in a separate file
    output = enriched.drop(*helper_columns)
    writer = output.write.mode("overwrite")
    writer.parquet(str(output_path))
    save_json(stats, stats_path)
    print(json.dumps(stats, indent=2))

    #show a few records for every way a record can end up in the output
    columns = ["title", "year", "wiki_title", "wiki_page_id", "source", "match_type"]
    print("[EXACT MATCH EXAMPLES]")
    exact = enriched.filter("match_type = 'exact'").orderBy("title", "year")
    exact.select(columns).show(3, truncate=False)

    print("[NEAR YEAR EXAMPLES] RT year, Wikipedia title")
    near = enriched.filter("match_type = 'near_year'").orderBy("title", "year")
    near.select(columns).show(3, truncate=False)

    print("[WIKIPEDIA ONLY EXAMPLES]")
    wiki_only = enriched.filter("source = 'wiki'").orderBy("wiki_page_id")
    wiki_only.select(columns).show(3, truncate=False)

    #show three ambiguous title and year combinations, they stay unmatched
    print("[AMBIGUOUS EXAMPLES]")
    ambiguous.orderBy(keys).show(3, truncate=False)

    #release the cached results after saving and previewing
    enriched.unpersist()
    pairs.unpersist()
    print(f"[DONE] {output_count} records -> {output_path}")
