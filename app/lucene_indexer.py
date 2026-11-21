import json #read the Spark export
from pathlib import Path

import lucene


def main():
    #start the JVM before importing Java classes
    lucene.initVM()
    from java.nio.file import Paths
    from org.apache.lucene.analysis.standard import StandardAnalyzer
    from org.apache.lucene.document import Document, Field, IntPoint, StoredField, StringField, TextField
    from org.apache.lucene.index import IndexWriter, IndexWriterConfig
    from org.apache.lucene.store import FSDirectory

    data_path = Path(__file__).resolve().parent / "data/spark"
    files = sorted((data_path / "lucene_input").glob("part-*.json"))
    if not files:
        raise SystemExit("No JSON files found. Run spark_pipeline.py lucene-export first.")

    #open a disk index and replace it on a successful rebuild
    index_path = data_path / "lucene_index"
    directory = FSDirectory.open(Paths.get(str(index_path)))
    analyzer = StandardAnalyzer()
    config = IndexWriterConfig(analyzer)
    config.setOpenMode(IndexWriterConfig.OpenMode.CREATE)
    writer = IndexWriter(directory, config)

    count = 0
    try:
        for path in files:
            with path.open(encoding="utf-8") as file:
                for line in file:
                    movie = json.loads(line)
                    document = Document()

                    #index text and store it for display
                    for name in ("title", "synopsis", "plot"):
                        value = movie.get(name)
                        if value:
                            document.add(TextField(name, value, Field.Store.YES))

                    #index each person as a separate value
                    for name in ("directors", "actors"):
                        for person in movie.get(name) or []:
                            document.add(TextField(name, person, Field.Store.YES))

                    #index exact genre values and store the original spelling
                    for genre in movie.get("genres") or []:
                        document.add(StringField("genres", genre.lower(), Field.Store.NO))
                        document.add(StoredField("genres", genre))

                    #index numbers for range filters and also store them for display
                    for name in ("year", "popcornmeter"):
                        value = movie.get(name)
                        if value is not None:
                            document.add(IntPoint(name, [value]))
                            document.add(StoredField(name, str(value)))

                    #store identifiers and financial values for display only
                    for name in ("url", "wiki_page_id", "wiki_title", "budget", "box_office"):
                        value = movie.get(name)
                        if value is not None:
                            document.add(StoredField(name, str(value)))

                    writer.addDocument(document)
                    count += 1

        #publish the completed index
        writer.close()
    except Exception:
        writer.rollback()
        raise
    finally:
        analyzer.close()
        directory.close()

    print(f"[INDEXED] {count} movies -> {index_path}")


if __name__ == "__main__":
    main()
