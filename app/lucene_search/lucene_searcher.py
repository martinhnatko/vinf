import argparse #choose the search mode

import lucene #PyLucene, runs Java Lucene from Python

from lucene_fields import INDEX_DIR, SEARCH_MODES


def print_results(searcher, query):
    #find the ten movies with the highest BM25 score
    top_docs = searcher.search(query, 10)
    hits = top_docs.scoreDocs
    if len(hits) == 0:
        print("No results")
        return

    stored_fields = searcher.storedFields()
    rank = 1
    for hit in hits:
        movie = stored_fields.document(hit.doc)
        title = movie.get("title")
        year = movie.get("year")
        print(f"{rank}. {title} ({year}) | score: {hit.score:.3f}")
        print("   " + movie.get("url"))

        #show which Wikipedia page was joined to this movie
        wiki_title = movie.get("wiki_title")
        if wiki_title:
            print("   wiki: " + wiki_title)

        rank += 1


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["baseline", "wiki", "full"], default="full")
    args = parser.parse_args()

    if not INDEX_DIR.is_dir():
        raise SystemExit("Index not found. Run lucene_indexer.py first.")

    #start Java before using Lucene classes
    lucene.initVM()
    from java.nio.file import Paths
    from org.apache.lucene.analysis.standard import StandardAnalyzer
    from org.apache.lucene.index import DirectoryReader
    from org.apache.lucene.queryparser.classic import MultiFieldQueryParser, QueryParserBase
    from org.apache.lucene.search import IndexSearcher
    from org.apache.lucene.store import FSDirectory

    #open the existing index only for reading
    directory = FSDirectory.open(Paths.get(str(INDEX_DIR)))
    reader = DirectoryReader.open(directory)
    searcher = IndexSearcher(reader)

    #the same analyzer as in the indexer, otherwise words would not match
    analyzer = StandardAnalyzer()

    #words without a field name are searched in the fields of the chosen mode
    fields = SEARCH_MODES[args.mode]
    query_parser = MultiFieldQueryParser(fields, analyzer)

    #PyLucene would call the static parse() method without this cast
    query_parser = QueryParserBase.cast_(query_parser)

    print(f"Mode: {args.mode}, default fields: {', '.join(fields)}")
    print("Examples: \"time travel\" | batman AND joker | interstelar~ | year:[2000 TO 2010]")

    #ask for queries until the user enters an empty line
    while True:
        text = input("\nQuery: ").strip()
        if not text:
            break

        #QueryParser understands AND, OR, "phrases", fuzzy~, field:value and ranges
        try:
            query = query_parser.parse(text)
        except lucene.JavaError:
            print("Invalid query")
            continue

        print_results(searcher, query)

    reader.close()
    directory.close()


if __name__ == "__main__":
    main()
