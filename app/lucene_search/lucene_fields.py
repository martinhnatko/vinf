from pathlib import Path #paths relative to app/


#app/ is one folder above this script
APP_DIR = Path(__file__).resolve().parent.parent
INPUT_DIR = APP_DIR / "data/spark/lucene_input"
INDEX_DIR = APP_DIR / "data/spark/lucene_index"


#the list names say which Lucene field type the indexer uses

#TextField, one text per movie, split into words for full-text search
TEXT_FIELDS = ["title", "synopsis", "plot"]

#TextField, a list of values, every name or genre is added separately
TEXT_LIST_FIELDS = [
    "directors",
    "actors",
    "screenwriters",
    "producers",
    "production_companies",
    "genres"
]

#StringField, the whole value is one term: both, rt or wiki
#source:wiki finds films only on Wikipedia, -source:wiki hides them
STRING_FIELDS = ["source"]

#IntPoint, a whole number for ranges like year:[2000 TO 2010] or runtime_minutes<=90
INT_POINT_FIELDS = ["year", "runtime_minutes"]

#LongPoint, a larger whole number (box office can be over 2 billion dollars)
#both are in US dollars, for example budget:[100000000 TO *] or box_office>=1000000000
LONG_POINT_FIELDS = ["budget", "box_office"]

#StoredField, only shown in results, it is not possible to search them
STORED_FIELDS = [
    "popcornmeter",
    "url",
    "wiki_page_id",
    "wiki_title"
]


#fields searched by a query without a field name, for example: time travel
DEFAULT_FIELDS = ["title", "synopsis", "plot", "directors", "actors"]


def create_query_parser(analyzer):
    #StandardQueryParser understands AND, OR, "phrases", fuzzy~, field:value
    #and also number ranges in IntPoint and LongPoint fields
    #Java classes can be imported only after lucene.initVM()
    import lucene
    from java.lang import Integer, Long
    from java.text import NumberFormat
    from java.util import HashMap, Locale
    from org.apache.lucene.queryparser.flexible.standard import StandardQueryParser
    from org.apache.lucene.queryparser.flexible.standard.config import PointsConfig
    from org.apache.lucene.queryparser.flexible.standard.config import StandardQueryConfigHandler

    parser = StandardQueryParser(analyzer)

    #words without a field name are searched in these fields
    fields = lucene.JArray("string")(DEFAULT_FIELDS)
    config = parser.getQueryConfigHandler()
    config.set(StandardQueryConfigHandler.ConfigurationKeys.MULTI_FIELDS, fields)

    #tell the parser which fields are numbers and how to read them
    number_format = NumberFormat.getIntegerInstance(Locale.ROOT)
    number_format.setGroupingUsed(False)
    points = HashMap()
    for name in INT_POINT_FIELDS:
        points.put(name, PointsConfig(number_format, Integer.class_))
    for name in LONG_POINT_FIELDS:
        points.put(name, PointsConfig(number_format, Long.class_))
    parser.setPointsConfigMap(points)

    return parser
