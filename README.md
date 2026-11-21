# Vyhľadávanie filmov na Rotten Tomatoes

Projekt na predmet VINF: vlastný crawler, extractor, invertovaný index s raw TF a konzolové vyhľadávanie nad názvami a synopsami filmov. Searcher podporuje dve IDF metódy a tri spôsoby skórovania.

## Požiadavky

- Git a Python 3.

## Klonovanie a spustenie

```bash
git clone https://github.com/martinhnatko/vinf.git
cd vinf
python3 app/rotten_tomatoes/crawler.py
python3 app/rotten_tomatoes/extractor.py
python3 app/tfidf_search/indexer.py
python3 app/tfidf_search/searcher.py
```

| Skript | Úloha a výstup |
| --- | --- |
| `crawler.py` | Stiahne HTML stránky do `app/data/raw/`. |
| `extractor.py` | Spracuje HTML, odstráni duplicity a zapíše `app/data/movies.jsonl`. |
| `indexer.py` | Vytvorí invertovaný index v `app/data/index.json`. |
| `searcher.py` | Spustí interaktívne vyhľadávanie nad dokumentmi a indexom. |

Pôvodný zber dát trval približne 16 hodín.

Konfigurácia je v [`app/config.json`](app/config.json). Cesty k dátam sa vyhodnocujú vzhľadom na adresár tohto súboru. Výstupné adresáre vytvárajú skripty automaticky.

## Vyhľadávanie nad priloženými dátami

Repozitár obsahuje `app/data/movies.jsonl` aj `app/data/index.json`. Po naklonovaní repozitára preto na vyskúšanie vyhľadávania stačí:

```bash
python3 app/tfidf_search/searcher.py
```

Surové HTML nie sú súčasťou repozitára. Pri obnove dát najprv spustite crawler; extractor a indexer prepíšu existujúce dátové súbory.

## Lokálne overenie Apache Spark

Používame PySpark 4.0.1 a Java 17. Inštalácia na macOS s Homebrew:

```bash
brew install openjdk@17
python3 -m venv app/.venv
source app/.venv/bin/activate
python -m pip install pyspark==4.0.1
```

Pred spustením nastavte v aktuálnom termináli cestu k Jave a aktivujte prostredie:

```bash
export JAVA_HOME="$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home"
source app/.venv/bin/activate
python app/spark_jobs/run.py
```

Skript spustí Spark v režime `local[*]`, načíta JSONL podľa `app/config.json`, vypíše počet filmov a zobrazí päť záznamov (názov, rok a režiséri). Nad aktuálnymi dátami očakávame `[COUNT] 20250 movies`.

Tento krok overuje lokálne prostredie a načítanie dát.

## Spark extrakcia Rotten Tomatoes HTML

Po nastavení Javy a aktivovaní prostredia spustite z koreňa projektu:

```bash
python app/spark_jobs/run.py rt
```

Skript vytvorí zoznam ciest k HTML súborom z adresára `raw_data_dir` a Spark ho rozdelí na partície pomocou `parallelize()`. V `mapPartitions()` vytvorí jeden existujúci `Extractor` na partíciu, načíta príslušné HTML súbory a pre každý zavolá `extract()`. Na driveri je iba zoznam ciest, obsah HTML čítajú workery. Kód extractora a konfiguráciu sprístupní workerom cez `addPyFile()` a `addFile()`.

Zoznam ciest zahŕňa aj `_it_always_rains_on_sunday.html`, ktorý `wholeTextFiles()` ignoruje pre úvodný podčiarkovník. Tento spôsob čítania je určený pre aktuálne lokálne spustenie; pri spustení na viacerých počítačoch by všetky workery potrebovali prístup k týmto cestám.

Duplicity odstráni zoskupením podľa všetkých extrahovaných polí okrem `source_file`. Zo zhodných záznamov ponechá najmenší názov zdrojového súboru. Záznamy bez URL zachová. Rovnakú URL s rozdielnymi údajmi zachová tiež a vypíše počet takýchto konfliktov.

Overené nad aktuálnymi HTML: 20 253 extrahovaných záznamov, 3 odstránené duplicity, 20 250 výsledných záznamov a 0 konfliktov URL. Porovnanie s pôvodným `movies.jsonl` cez `exceptAll()` v oboch smeroch našlo 0 rozdielnych záznamov vo všetkých poliach vrátane `source_file`, bez ohľadu na poradie riadkov.

Výsledok uloží ako Parquet do `app/data/spark/rt_movies/`. Opakované spustenie prepíše tento Spark výstup; pôvodný `movies.jsonl` zostane zachovaný.

Režim `local[*]` spracúva partície paralelne na tomto počítači.

## Načítanie Wikipedia XML dumpu

Používame celý anglický dump `pages-articles-multistream` zo snapshotu `20261101`: 71 súborov `.bz2`, spolu 27 019 462 663 B. Zdroj: [Wikimedia dumps](https://dumps.wikimedia.org/enwiki/20261101/).

Stiahnutie z koreňa projektu:

```bash
python3 app/wikipedia/download_dump.py
```

Skript načíta zoznam súborov z `dumpstatus.json`, sťahuje ich postupne do `wiki_dump_dir` z `app/config.json` (`app/data/wiki/parts/`) a každý overí cez md5. Už stiahnuté súbory preskočí, takže sa dá po prerušení spustiť znova. Súbory nerozbaľujeme, Spark číta `.bz2` priamo.

Po nastavení Javy a aktivovaní prostredia:

```bash
python app/spark_jobs/run.py wiki
```

Na rýchlu ukážku nad jedným dielom pridajte `--wiki-file app/data/wiki/parts/NAZOV_DIELU.bz2`.

Spark používa vstavaný XML reader s `rowTag="page"`: jeden riadok DataFrame zodpovedá celému `<page>`, aj keď článok zaberá veľa riadkov XML. Explicitná schéma načíta názov, namespace, page ID, redirect a text revízie. Režim `FAILFAST` zastaví spracovanie pri chybe XML namiesto tichého zahodenia záznamu.

`id` je identifikátor stránky; `revision.id` je identifikátor konkrétnej úpravy. Wikitext je v `revision.text._VALUE`, pretože XML element `<text>` obsahuje aj atribúty. Vnútorný obsah je stále wikitext so šablónami, wiki odkazmi a nadpismi.

Pri viacriadkovom XML vstavaný reader Sparku 4.0.1 nerozdelí jeden súbor medzi viac vstupných partícií. Tento test má jednu vstupnú partíciu; pri spracovaní väčšieho rozsahu načítame viac dielov naraz, ktoré Spark môže čítať paralelne. Celý dump sa nezhromažďuje v pamäti Python drivera. Do cache sa ukladajú iba malé metadáta a `collect()` prenesie len tri ukážky skrátené na 1 000 znakov. [Dokumentácia XML](https://spark.apache.org/docs/4.0.1/sql-data-sources-xml.html), [implementácia čítania](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/xml/XmlDataSource.scala).

Overené výsledky pre tento diel:

| Metrika | Hodnota |
| --- | ---: |
| Komprimovaný súbor | 300 985 503 B |
| Rozbalené XML | 1 136 352 456 B |
| Všetky `<page>` záznamy | 27 352 |
| Hlavný namespace (`ns = 0`) bez redirectov | 20 910 |

Tieto počty zahŕňajú rôzne témy, nie iba filmy. Výsledky a tri krátke ukážky wikitextu sa ukladajú do `app/data/spark/wiki_check.json`.

## REGEX extrakcia filmov z Wikipédie

Po nastavení Javy a aktivovaní prostredia:

```bash
python app/spark_jobs/run.py wiki-movies
```

Spark vynechá redirecty a stránky mimo hlavného namespace. Filmy vyberie podľa tohto REGEXu nad wikitextom prevedeným na malé písmená:

```python
r"\{\{infobox film\s*\|"
```

Za názvom šablóny očakávame prvý parameter `|`, takže pravidlo nevyberie `Infobox film series`. Filmové články bez tejto šablóny nezahrnieme. Vybrané články Spark rozdelí cez `repartition()` a vlastná extrakcia beží v `mapPartitions()` na workeroch.

Extrahujeme `wiki_page_id`, `wiki_title`, `wiki_year`, `wiki_year_source`, `plot`, `budget` a `box_office`.

Rozpočet je v parametri `budget`, tržby v `gross`. Parametre hľadáme od začiatku filmového infoboxu po prvú sekciu článku. Nehľadáme koniec infoboxu pomocou prvého `}}`, pretože aj vnorené šablóny sa takto uzatvárajú. Pre každý parameter vezmeme prvý zodpovedajúci riadok:

```python
pattern = r"^\|[ \t]*" + name + r"[ \t]*=[ \t]*(.*)"
```

`[ \t]*` povoľuje medzery a tabulátory, ale neprejde na ďalší riadok. Prázdny `budget` tak omylom neprevezme hodnotu nasledujúceho parametra. Pred extrakciou odstránime komentáre a referencie vrátane viacriadkových referencií. Viacriadkové hodnoty samotných parametrov nepodporujeme.

Dej vyberáme podľa jednoduchého REGEXu pre nadpis:

```python
r"^== *(Plot|Plot summary|Synopsis) *=="
```

Text končí pri nasledujúcom nadpise druhej úrovne (`^==[^=]`). Podsekcie tretej úrovne zostanú súčasťou deja. Základné čistenie odstráni referencie, komentáre, HTML tagy a tučné/kurzívne formátovanie, ponechá viditeľné popisy wiki odkazov a zjednotí medzery. Neimplementujeme všeobecný parser wikitextu ani vyhodnocovanie všetkých šablón.

Rok má prednosť zo suffixu názvu, napríklad `(1989 film)` alebo `(1930 American film)`. Inak vezmeme prvý samostatný štvorciferný rok z riadku `released`. Funguje tak aj `{{Film date|df=yes|1997|1|17|...}}`. Zdroj uložíme ako `title` alebo `released`. Je to rok podľa Wikipédie; môže sa líšiť od roku vydania na Rotten Tomatoes. Chýbajúce údaje zostanú `null`.

Finančné údaje zostávajú textové, bez prevodu mien alebo rozsahov. Napríklad Blade Runner má `$30 million` a `$41.8 million`. Nepodporované šablóny ako `{{US$|...}}` ponechávame vo výslednom texte. Nájdená neprázdna hodnota preto nemusí byť úplne vyčistená.

Výsledný dataset je v `app/data/spark/wiki_movies/` vo formáte Parquet, štatistiky v `app/data/spark/wiki_stats.json`. Opakované spustenie prepíše iba tieto výstupy.

Overené na našom jednom diele dumpu:

| Metrika | Počet filmov |
| --- | ---: |
| Filmový infobox | 123 |
| Nájdený dej | 117 |
| Nájdený rozpočet | 107 |
| Nájdené tržby | 102 |
| Nájdený rok | 121 |

Infobox je jednoduchý filter, nie záruka samostatného filmu. Vo vzorke vybral aj `Carry On (franchise)` a `Why We Fight`, pri ktorých naše pravidlá nenašli rok. Tieto záznamy zachováme s `wiki_year = null`; pri plánovanom JOIN-e podľa názvu a roku sa automaticky nepripoja.

## JOIN Rotten Tomatoes a Wikipédie

Režim `join` používa existujúce Parquet datasety `rt_movies` a `wiki_movies`. Po nastavení Javy a aktivovaní prostredia spustite z koreňa projektu:

```bash
python app/spark_jobs/run.py join
```

Názvy na oboch stranách prevedieme na malé písmená, zjednotíme medzery a bežné varianty apostrofov a pomlčiek. Z názvu Wikipédie navyše odstránime koncové rozlíšenie `(film)` alebo `(YEAR ...film)`, napríklad `(1997 film)` či `(2021 American film)`. Ostatné zátvorky a interpunkciu zachováme. Pôvodné názvy vo výstupe nemeníme.

Matching key je dvojica `match_title` a `match_year`. RT rok musí byť rovnaký ako `wiki_year`; nepoužívame toleranciu rokov ani fuzzy matching. Chýbajúci alebo prázdny názov, chýbajúci rok a Wikipedia záznam bez page ID sa automaticky nepárujú.

Spark cez `groupBy()` spočíta RT aj wiki záznamy pre každý kľúč. Povolené sú iba kľúče s `rt_candidates = 1` a `wiki_candidates = 1`. Ak má rovnakú dvojicu viac RT filmov alebo viac wiki záznamov, nevyberáme náhodného kandidáta. Pri nejednoznačnosti zachováme RT filmy bez pripojených wiki polí.

Na záver použijeme DataFrame `LEFT JOIN` medzi všetkými RT filmami a wiki záznamami s povolenými kľúčmi. Výstup obsahuje všetky pôvodné RT polia a navyše `wiki_page_id`, `wiki_title`, `plot`, `budget`, `box_office`. Pri nespárovaných filmoch sú tieto polia `null`. Pomocné matching stĺpce do výsledného datasetu neukladáme.

Výstupy:

- `app/data/spark/enriched_movies/` – obohatené filmy vo formáte Parquet.
- `app/data/spark/join_stats.json` – vstupné a výstupné počty, spojené a nespárované RT filmy, unikátne wiki page ID a počet nejednoznačných kľúčov.

Opakované spustenie prepíše tieto dva výstupy. Počet výsledných riadkov sa kontroluje oproti počtu vstupných RT filmov. Počet unikátnych pripojených Wikipedia stránok počítame cez `select("wiki_page_id").distinct().count()` nad úspešnými spojeniami.

Overené výsledky pre súčasný jeden diel wiki dumpu:

| Metrika | Počet |
| --- | ---: |
| Vstupné RT filmy | 20 250 |
| Vstupné wiki články s filmovým infoboxom | 123 |
| Výstupné RT filmy | 20 250 |
| Úspešne spojené RT filmy | 60 |
| Unikátne pripojené wiki page ID | 60 |
| Nespárované RT filmy | 20 190 |
| Nejednoznačné kľúče zastúpené v RT dátach | 20 |

Nespárovanie pri tomto malom wiki datasete neznamená, že film nemá článok na Wikipédii. Dôvodom môže byť aj rozdielny názov či rok, napríklad festivalová premiéra oproti lokálnemu vydaniu.

Skutočné príklady úspešných spojení:

| RT názov | Rok | Wiki názov | Wiki page ID |
| --- | ---: | --- | ---: |
| 12 Monkeys | 1995 | 12 Monkeys | 30575 |
| Barry Lyndon | 1975 | Barry Lyndon | 4227 |
| Batman | 1966 | Batman (1966 film) | 4727 |
| Batman | 1989 | Batman (1989 film) | 4726 |
| Batman & Robin | 1997 | Batman & Robin (film) | 4729 |

Medzi skutočné nejednoznačné RT kľúče patria `Alone (2020)`, `American Woman (2019)` a `Ava (2017)`, každý s dvoma RT záznamami. V aktuálnom wiki diele tieto kľúče nemajú kandidáta (`wiki_candidates = null`). Režim vypíše pôvodné názvy, roky, URL a počty kandidátov, aby bolo zrejmé, na ktorej strane vzniká nejednoznačnosť.

Porovnanie všetkých pôvodných RT polí pred a po JOIN-e cez `exceptAll()` v oboch smeroch našlo 0 rozdielov. Samostatné malé testovacie dáta overili rozdielne roky rovnakého názvu, duplicity na oboch stranách, chýbajúce kľúče, zachovanie významových zátvoriek a počítanie unikátnych wiki page ID.

## PyLucene index a konzolové vyhľadávanie

Po spustení Docker Desktop použite z koreňa projektu obraz z prednášky. Príkazy nižšie odkazujú na obraz overený na Apple Silicon s PyLucene 10.0.0.

```bash
image=coady/pylucene@sha256:4a37ca24019a9f1d2d94196323ccc8d7b465174d9229b2328429749989d4d05e
docker pull "$image"
export JAVA_HOME="$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home"
source app/.venv/bin/activate
python app/spark_jobs/run.py lucene-export
docker run --rm -v "$PWD/app:/app" --entrypoint python "$image" /app/lucene_search/lucene_indexer.py
docker run --rm -it -v "$PWD/app:/app:ro" --entrypoint python "$image" /app/lucene_search/lucene_searcher.py --mode full
```

Spark exportuje `enriched_movies` do súborov JSONL v `app/data/spark/lucene_input/`. Indexer vytvorí jeden Lucene dokument na film a uloží index do `app/data/spark/lucene_index/`. Index obnovte po zmene vstupných dát. Searcher otvorí existujúci index na čítanie a pýta sa na dopyty, kým nezadáte prázdny riadok.

| Súbor | Úloha |
| --- | --- |
| `lucene_fields.py` | Spoločné cesty, zoznamy polí a režimy vyhľadávania. |
| `lucene_indexer.py` | Vytvorí index. |
| `lucene_searcher.py` | Konzolové vyhľadávanie. |
| `compare.py` | Porovnanie starého TF-IDF a troch režimov Lucene. |

Polia indexu:

| Pole | Typ | Použitie |
| --- | --- | --- |
| `title`, `synopsis`, `plot` | TextField | fulltext |
| `directors`, `actors`, `screenwriters`, `producers`, `production_companies`, `genres` | TextField, jedna hodnota pre každé meno/žáner | fulltext, napr. `actors:"tom hanks"` |
| `year` | StringField | rozsah `year:[2000 TO 2010]` |
| `popcornmeter`, `url`, `wiki_page_id`, `wiki_title`, `budget`, `box_office` | StoredField | iba zobrazenie |

`year` je StringField, pretože `QueryParser` porovnáva rozsah lexikograficky. Roky majú vždy štyri číslice, preto je textové poradie rovnaké ako číselné.

Režim `--mode` určuje polia pre slová bez názvu poľa:

| Režim | Predvolené polia |
| --- | --- |
| `baseline` | `title`, `synopsis` (rovnaké dáta ako starý TF-IDF) |
| `wiki` | + `plot` z Wikipédie |
| `full` (predvolený) | + `directors`, `actors` |

Všetky typy dopytov sa píšu priamo do dopytu a spracuje ich `QueryParser`:

| Druh dopytu | Príklad |
| --- | --- |
| Fulltext (OR) | `dream subconscious secrets` |
| Boolean | `batman AND joker`, `batman OR joker`, `batman NOT joker` |
| Fráza | `"time travel"` |
| Fuzzy | `interstelar~` |
| Konkrétne pole | `directors:"christopher nolan"`, `plot:"roy batty"` |
| Rozsah | `genres:horror AND year:[1975 TO 1980]` |

Porovnanie so starým vyhľadávačom (classic IDF + cosine) na otázkach z prvého odovzdania:

```bash
docker run --rm -v "$PWD/app:/app" --entrypoint python "$image" /app/lucene_search/compare.py
```

Skript vypíše DokuWiki tabuľky s poradím očakávaného filmu a časmi (priemer 20 opakovaní). Úplné top 10 zoznamy uloží do `app/data/spark/lucene_comparison.json`.
