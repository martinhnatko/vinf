# VINF – vyhľadávač filmov (Rotten Tomatoes + Wikipédia)

## Obsah

| Priečinok | Skripty | Úloha |
| --- | --- | --- |
| `app/rotten_tomatoes/` | `crawler.py`, `extractor.py` | stiahnutie RT stránok a extrakcia filmov |
| `app/tfidf_search/` | `indexer.py`, `searcher.py` | vlastný TF-IDF index a vyhľadávanie (1. časť) |
| `app/spark_jobs/` | `run.py` + jeden súbor na krok | spracovanie RT a Wikipédie v Sparku, JOIN |
| `app/lucene_search/` | `lucene_indexer.py`, `lucene_searcher.py`, `compare.py` | PyLucene index, vyhľadávanie, porovnanie so starým indexom |

Nastavenia sú v `app/config.json`. Cesty v ňom sa berú vzhľadom na priečinok `app/`.

V repozitári sú iba `app/data/movies.jsonl` a `app/data/index.json`. Surové HTML (≈ 4 GB), Wikipedia dump (≈ 27 GB) a výstupy Sparku sa vytvoria spustením skriptov.

## Požiadavky

- Python 3
- Java 17 a PySpark 4.0.1 (Spark časť)
- Docker (Lucene časť)

```bash
brew install openjdk@17
python3 -m venv app/.venv
source app/.venv/bin/activate
python -m pip install pyspark==4.0.1
```

Pred každým spustením Sparku v novom termináli:

```bash
export JAVA_HOME="$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home"
source app/.venv/bin/activate
```

## postup

**1. Rotten Tomatoes** (crawler beží približne 16 hodín)

```bash
python3 app/rotten_tomatoes/crawler.py     # -> app/data/raw/
python3 app/rotten_tomatoes/extractor.py   # -> app/data/movies.jsonl
python3 app/tfidf_search/indexer.py        # -> app/data/index.json
```

**2. Wikipedia dump** (71 súborov `.bz2`, spolu 27 GB)

Zo stránky [dumps.wikimedia.org/enwiki/20261101](https://dumps.wikimedia.org/enwiki/20261101/) stiahnuť všetky diely `enwiki-20261101-pages-articles-multistreamN.xml-p….bz2` (bez súborov s `index` v názve) do `app/data/wiki/parts/`. Súbory sa nerozbaľujú.

**3. Spark** (výstupy v `app/data/spark/`)

```bash
python app/spark_jobs/run.py rt             # RT HTML -> rt_movies/
python app/spark_jobs/run.py wiki           # štatistika dumpu -> wiki_check.json (≈ 17 min)
python app/spark_jobs/run.py wiki-movies    # filmy z Wikipédie -> wiki_movies/ (≈ 19 min)
python app/spark_jobs/run.py join           # JOIN -> enriched_movies/
python app/spark_jobs/run.py lucene-export  # Parquet -> lucene_input/ (JSON pre Lucene)
```

Na rýchly test na jednom diele dumpu stačí pridať `--wiki-file app/data/wiki/parts/NAZOV_DIELU.bz2` ku krokom `wiki` a `wiki-movies`.

Spark beží lokálne (`local[*]`) s 8 GB pamäte, nastavenie je v `app/spark_jobs/common.py`.

**4. Lucene** (PyLucene 10.0.0 v Dockeri)

```bash
image=coady/pylucene@sha256:4a37ca24019a9f1d2d94196323ccc8d7b465174d9229b2328429749989d4d05e

# vytvorí index -> app/data/spark/lucene_index/
docker run --rm -v "$PWD/app:/app" --entrypoint python "$image" /app/lucene_search/lucene_indexer.py

# interaktívne vyhľadávanie
docker run --rm -it -v "$PWD/app:/app:ro" --entrypoint python "$image" /app/lucene_search/lucene_searcher.py

# porovnanie so starým TF-IDF indexom -> app/data/spark/lucene_comparison.json
docker run --rm -v "$PWD/app:/app" --entrypoint python "$image" /app/lucene_search/compare.py
```

Príklady dopytov: `time travel`, `batman AND joker`, `plot:"roy batty"`, `interstelar~`, `year:[2000 TO 2010]`, `year>=2000`, `budget:[100000000 TO *]`, `box_office>=1000000000`, `batman -source:wiki`. Prázdny riadok ukončí vyhľadávanie.
