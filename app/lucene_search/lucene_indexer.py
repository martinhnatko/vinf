import json #read movies exported by Spark

import lucene #PyLucene, runs Java Lucene from Python

from lucene_fields import INDEX_DIR, INPUT_DIR, INT_POINT_FIELDS, LONG_POINT_FIELDS
from lucene_fields import STORED_FIELDS, STRING_FIELDS, TEXT_FIELDS, TEXT_LIST_FIELDS


def create_document(movie):
    #Java classes can be imported only after lucene.initVM()
    from org.apache.lucene.document import Document, Field, IntPoint, LongPoint
    from org.apache.lucene.document import StoredField, StringField, TextField

    document = Document()

    #TextField: the analyzer splits text into lowercase words
    for name in TEXT_FIELDS:
        value = movie.get(name)
        if value:
            document.add(TextField(name, value, Field.Store.YES))

    #the same field can be added more times, once for every person or genre
    for name in TEXT_LIST_FIELDS:
        values = movie.get(name)
        if not values:
            continue
        for value in values:
            document.add(TextField(name, value, Field.Store.YES))

    #StringField: the whole value is one term, not split into words
    for name in STRING_FIELDS:
        value = movie.get(name)
        if value is not None:
            document.add(StringField(name, value, Field.Store.YES))

    #IntPoint and LongPoint: numbers for ranges like year:[2000 TO 2010]
    #a Point field is only searchable, StoredField with the same name keeps it for printing
    for name in INT_POINT_FIELDS:
        value = movie.get(name)
        if value is not None:
            document.add(IntPoint(name, int(value)))
            document.add(StoredField(name, int(value)))

    for name in LONG_POINT_FIELDS:
        value = movie.get(name)
        if value is not None:
            document.add(LongPoint(name, int(value)))
            #stored as text, PyLucene would choose the int version and break numbers over 2 billion
            document.add(StoredField(name, str(value)))

    #StoredField: saved for printing results, not searchable
    for name in STORED_FIELDS:
        value = movie.get(name)
        if value is not None:
            document.add(StoredField(name, str(value)))

    return document


def main():
    #Spark saves the export as several part files
    files = sorted(INPUT_DIR.glob("part-*.json"))
    if not files:
        raise SystemExit("No input files. Run: python app/spark_jobs/run.py lucene-export")

    #start Java before using Lucene classes
    lucene.initVM()
    from java.nio.file import Paths
    from org.apache.lucene.analysis.standard import StandardAnalyzer
    from org.apache.lucene.index import IndexWriter, IndexWriterConfig
    from org.apache.lucene.store import FSDirectory

    #CREATE replaces the old index with a new one
    directory = FSDirectory.open(Paths.get(str(INDEX_DIR)))
    analyzer = StandardAnalyzer()
    config = IndexWriterConfig(analyzer)
    config.setOpenMode(IndexWriterConfig.OpenMode.CREATE)
    writer = IndexWriter(directory, config)

    #one JSON line is one movie and one Lucene document
    count = 0
    for path in files:
        with path.open(encoding="utf-8") as file:
            for line in file:
                movie = json.loads(line)
                document = create_document(movie)
                writer.addDocument(document)
                count += 1

    #save the index to disk
    writer.commit()
    writer.close()
    directory.close()

    print(f"[INDEXED] {count} movies -> {INDEX_DIR}")


if __name__ == "__main__":
    main()
