import json #save the comparison
import sys #find the old TF-IDF searcher
import time #measure search time

import lucene #PyLucene, runs Java Lucene from Python

from lucene_fields import APP_DIR, INDEX_DIR, create_query_parser

#the old searcher from the first part of the project is in another folder
sys.path.append(str(APP_DIR / "tfidf_search"))
from searcher import Searcher


#questions from the first submission and the movie we expect
#the year is needed, Wikipedia has more films with the same title
QUERIES = [
    ["matthew mcconaughey travels through a wormhole movie", "Interstellar (2014)"],
    ["movie about a serial killer who uses the seven deadly sins", "Seven (1995)"],
    ["thief entering people's dreams to steal secrets movie", "Inception (2010)"],
    ["which movie is about the physicist from the manhattan project who built the atomic bomb?", "Oppenheimer (2023)"],
    ["movie about jordan belfort", "The Wolf of Wall Street (2013)"],
    ["roy batty", "Blade Runner (1982)"]
]

#lucene_rt searches only RT films, the same films as the old TF-IDF index
#lucene searches all films, also the ones only on Wikipedia
LUCENE_VARIANTS = [
    ["lucene_rt", True],
    ["lucene", False]
]

#how many times every query runs when measuring time
REPEATS = 20


def tfidf_top10(searcher, text):
    results = searcher.search(text, "cosine")
    titles = []
    for document_id, score in results:
        movie = searcher.movies[document_id]
        titles.append(f"{movie['title']} ({movie['year']})")
    return titles


def lucene_top10(index_searcher, query):
    hits = index_searcher.search(query, 10).scoreDocs
    stored_fields = index_searcher.storedFields()
    titles = []
    for hit in hits:
        movie = stored_fields.document(hit.doc)
        titles.append(f"{movie.get('title')} ({movie.get('year')})")
    return titles


def measure_ms(function, argument_1, argument_2):
    #run once before measuring, the first run is always slower
    function(argument_1, argument_2)

    start = time.perf_counter()
    for i in range(REPEATS):
        function(argument_1, argument_2)
    end = time.perf_counter()
    return (end - start) * 1000 / REPEATS


def find_rank(titles, expected):
    #position of the expected movie in the top 10, or "-" when missing
    rank = 1
    for title in titles:
        if title == expected:
            return str(rank)
        rank += 1
    return "-"


def main():
    #old index: classic IDF and cosine, options 1 and 2 in searcher.py
    tfidf_searcher = Searcher(APP_DIR / "config.json", "classic")

    lucene.initVM()
    from java.nio.file import Paths
    from org.apache.lucene.analysis.standard import StandardAnalyzer
    from org.apache.lucene.index import DirectoryReader
    from org.apache.lucene.queryparser.flexible.standard import QueryParserUtil
    from org.apache.lucene.search import IndexSearcher
    from org.apache.lucene.store import FSDirectory

    directory = FSDirectory.open(Paths.get(str(INDEX_DIR)))
    reader = DirectoryReader.open(directory)
    index_searcher = IndexSearcher(reader)
    analyzer = StandardAnalyzer()
    query_parser = create_query_parser(analyzer)

    results = []
    for text, expected in QUERIES:
        result = {"query": text, "expected": expected, "variants": {}}

        titles = tfidf_top10(tfidf_searcher, text)
        milliseconds = measure_ms(tfidf_top10, tfidf_searcher, text)
        result["variants"]["tfidf"] = {"top10": titles, "ms": milliseconds}

        for name, only_rt in LUCENE_VARIANTS:
            #escape characters like ? so the question is plain text, not a wildcard
            query_text = QueryParserUtil.escape(text)

            #+(...) the question must match, -source:wiki removes films only on Wikipedia
            if only_rt:
                query_text = "+(" + query_text + ") -source:wiki"
            query = query_parser.parse(query_text, None)

            titles = lucene_top10(index_searcher, query)
            milliseconds = measure_ms(lucene_top10, index_searcher, query)
            result["variants"][name] = {"top10": titles, "ms": milliseconds}

        results.append(result)

    reader.close()
    directory.close()

    output_path = APP_DIR / "data/spark/lucene_comparison.json"
    with output_path.open("w", encoding="utf-8") as file:
        json.dump(results, file, ensure_ascii=False, indent=2)

    #print a DokuWiki table with the rank of the expected movie
    variants = ["tfidf", "lucene_rt", "lucene"]
    header = "^ TF-IDF ^ Lucene (RT) ^ Lucene (RT + wiki) ^"
    print("^ Dopyt ^ Očakávaný film " + header)
    for result in results:
        row = "| " + result["query"] + " | " + result["expected"] + " |"
        for variant in variants:
            titles = result["variants"][variant]["top10"]
            row += " " + find_rank(titles, result["expected"]) + " |"
        print(row)

    print()
    print("^ Dopyt [ms] " + header)
    for result in results:
        row = "| " + result["query"] + " |"
        for variant in variants:
            milliseconds = result["variants"][variant]["ms"]
            row += f" {milliseconds:.3f} |"
        print(row)

    print(f"\n[DONE] Full top 10 lists -> {output_path}")


if __name__ == "__main__":
    main()
