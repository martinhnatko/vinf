import argparse #read the query and optional filters
from pathlib import Path

import lucene


def search(searcher, parser, text, args):
    from org.apache.lucene.document import IntPoint
    from org.apache.lucene.index import Term
    from org.apache.lucene.queryparser.classic import ParseException
    from org.apache.lucene.search import BooleanClause, BooleanQuery, TermQuery

    #let Lucene parse Boolean operators, phrases, fuzzy terms and field names
    try:
        query = parser.parse(text)
    except lucene.JavaError as error:
        if ParseException.instance_(error.getJavaException()):
            raise ValueError(f"Invalid Lucene query: {text}") from error
        raise

    #add filters without changing the text relevance score
    builder = BooleanQuery.Builder()
    builder.add(query, BooleanClause.Occur.MUST)
    if args.year:
        year_filter = IntPoint.newRangeQuery("year", args.year[0], args.year[1])
        builder.add(year_filter, BooleanClause.Occur.FILTER)
    if args.popcornmeter:
        score_filter = IntPoint.newRangeQuery("popcornmeter", args.popcornmeter[0], args.popcornmeter[1])
        builder.add(score_filter, BooleanClause.Occur.FILTER)
    if args.genre:
        genre_filter = TermQuery(Term("genres", args.genre.strip().lower()))
        builder.add(genre_filter, BooleanClause.Occur.FILTER)

    #find the ten highest scoring films and print their stored values
    hits = searcher.search(builder.build(), 10)
    if not hits.scoreDocs:
        print("No results.")
    stored = searcher.storedFields()
    for rank, hit in enumerate(hits.scoreDocs, start=1):
        movie = stored.document(hit.doc)
        title = movie.get("title") or "Untitled"
        year = movie.get("year") or "unknown year"
        print(f"{rank}. {title} ({year}) | score {hit.score:.3f}")
        print("   " + (movie.get("url") or ""))
        if args.details:
            for name in ("synopsis", "plot", "wiki_title", "wiki_page_id", "budget", "box_office",
                         "directors", "actors", "genres", "popcornmeter"):
                values = movie.getValues(name)
                if values:
                    print(f"   {name}: {', '.join(values)}")


def main():
    cli = argparse.ArgumentParser()
    cli.add_argument("query", nargs="?", help="Lucene query. Omit for interactive search.")
    cli.add_argument("--baseline", action="store_true", help="Default to title and synopsis only.")
    cli.add_argument("--year", type=int, nargs=2, metavar=("FROM", "TO"))
    cli.add_argument("--popcornmeter", type=int, nargs=2, metavar=("MIN", "MAX"))
    cli.add_argument("--genre", help="Exact genre name, ignoring case.")
    cli.add_argument("--details", action="store_true", help="Show stored movie fields.")
    args = cli.parse_args()

    if args.year and args.year[0] > args.year[1]:
        cli.error("--year requires FROM <= TO")
    if args.popcornmeter and not 0 <= args.popcornmeter[0] <= args.popcornmeter[1] <= 100:
        cli.error("--popcornmeter requires 0 <= MIN <= MAX <= 100")

    index_path = Path(__file__).resolve().parent / "data/spark/lucene_index"
    if not index_path.is_dir():
        raise SystemExit("Lucene index not found. Run lucene_indexer.py first.")

    #start the JVM and open the existing index for reading
    lucene.initVM()
    from java.nio.file import Paths
    from org.apache.lucene.analysis.standard import StandardAnalyzer
    from org.apache.lucene.index import DirectoryReader
    from org.apache.lucene.queryparser.classic import MultiFieldQueryParser, QueryParserBase
    from org.apache.lucene.search import IndexSearcher
    from org.apache.lucene.store import FSDirectory

    directory = FSDirectory.open(Paths.get(str(index_path)))
    reader = DirectoryReader.open(directory)
    searcher = IndexSearcher(reader)
    analyzer = StandardAnalyzer()

    #use the same analyzer as the indexer and Lucene's default BM25 scoring
    fields = ["title", "synopsis"]
    if not args.baseline:
        fields.append("plot")
    parser = MultiFieldQueryParser(fields, analyzer)
    #select the instance parse method instead of PyLucene's static overload
    parser = QueryParserBase.cast_(parser)

    try:
        if args.query is not None:
            try:
                search(searcher, parser, args.query, args)
            except ValueError as error:
                cli.error(str(error))
            return

        #reuse the open index for multiple queries
        while True:
            try:
                query = input("Query (empty to exit): ").strip()
            except EOFError:
                break
            if not query:
                break
            try:
                search(searcher, parser, query, args)
            except ValueError as error:
                print(error)
    finally:
        reader.close()
        analyzer.close()
        directory.close()


if __name__ == "__main__":
    main()
