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

#StringField, the whole value is one term, used for ranges like year:[2000 TO 2010]
STRING_FIELDS = ["year"]

#StoredField, only shown in results, it is not possible to search them
STORED_FIELDS = [
    "popcornmeter",
    "url",
    "wiki_page_id",
    "wiki_title",
    "budget",
    "box_office"
]


#fields searched by a query without a field name, for example: time travel
#baseline uses the same fields as the old TF-IDF index, full adds wiki plot and people
SEARCH_MODES = {
    "baseline": ["title", "synopsis"],
    "full": ["title", "synopsis", "plot", "directors", "actors"]
}
