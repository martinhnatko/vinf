from pathlib import Path #paths relative to app/


#app/ is one folder above this script
APP_DIR = Path(__file__).resolve().parent.parent
INPUT_DIR = APP_DIR / "data/spark/lucene_input"
INDEX_DIR = APP_DIR / "data/spark/lucene_index"


#one text value per movie, analyzed into words for full-text search
TEXT_FIELDS = ["title", "synopsis", "plot"]

#lists of values, every name or genre is added as a separate value
LIST_FIELDS = [
    "directors",
    "actors",
    "screenwriters",
    "producers",
    "production_companies",
    "genres"
]

#values that are only shown in results, it is not possible to search them
DISPLAY_FIELDS = [
    "popcornmeter",
    "url",
    "wiki_page_id",
    "wiki_title",
    "budget",
    "box_office"
]


#fields searched by a query without a field name, for example: time travel
#each mode adds one change, so we can compare what caused a different result
SEARCH_MODES = {
    "baseline": ["title", "synopsis"],
    "wiki": ["title", "synopsis", "plot"],
    "full": ["title", "synopsis", "plot", "directors", "actors"]
}
