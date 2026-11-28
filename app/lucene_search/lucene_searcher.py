import lucene #PyLucene, runs Java Lucene from Python

from lucene_fields import DEFAULT_FIELDS, INDEX_DIR, create_query_parser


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
        source = movie.get("source")
        print(f"{rank}. {title} ({year}) | source: {source} | score: {hit.score:.3f}")

        #films only on Wikipedia have no RT url, show the Wikipedia link instead
        wiki_title = movie.get("wiki_title")
        url = movie.get("url")
        if url:
            print("   " + url)
        else:
            print("   https://en.wikipedia.org/wiki/" + wiki_title.replace(" ", "_"))

        #show which Wikipedia page was joined to this movie
        if wiki_title:
            print("   wiki: " + wiki_title)

        #budget and box office in US dollars, printed with thousands separators
        budget = movie.get("budget")
        if budget:
            print(f"   budget: ${int(budget):,}")
        box_office = movie.get("box_office")
        if box_office:
            print(f"   box office: ${int(box_office):,}")

        rank += 1


def main():
    if not INDEX_DIR.is_dir():
        raise SystemExit("Index not found. Run lucene_indexer.py first.")

    #start Java before using Lucene classes
    lucene.initVM()
    from java.nio.file import Paths
    from org.apache.lucene.analysis.standard import StandardAnalyzer
    from org.apache.lucene.index import DirectoryReader
    from org.apache.lucene.search import IndexSearcher
    from org.apache.lucene.store import FSDirectory

    #open the existing index only for reading
    directory = FSDirectory.open(Paths.get(str(INDEX_DIR)))
    reader = DirectoryReader.open(directory)
    searcher = IndexSearcher(reader)

    #the same analyzer as in the indexer, otherwise words would not match
    analyzer = StandardAnalyzer()

    #words without a field name are searched in DEFAULT_FIELDS
    query_parser = create_query_parser(analyzer)

    print(f"Default fields: {', '.join(DEFAULT_FIELDS)}")
    print("Examples: \"time travel\" | batman AND joker | interstelar~ | year:[2000 TO 2010]")
    print("          year>=2000 | budget:[100000000 TO *] | box_office>=1000000000")
    print("          source:wiki (only Wikipedia) | batman -source:wiki (without Wikipedia only films)")

    #ask for queries until the user enters an empty line
    while True:
        text = input("\nQuery: ").strip()
        if not text:
            break

        #the second argument is the default field, None means use DEFAULT_FIELDS
        try:
            query = query_parser.parse(text, None)
        except lucene.JavaError:
            print("Invalid query")
            continue

        print_results(searcher, query)

    reader.close()
    directory.close()


if __name__ == "__main__":
    main()
