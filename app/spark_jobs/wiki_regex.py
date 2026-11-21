import re #extract film information from wikitext

from html import unescape #decode text such as &nbsp;


#this file has no Spark code, Spark workers call extract_wiki_movies()

#the template name must be followed by its first parameter
FILM_PATTERN = r"\{\{infobox film\s*\|"


def remove_wiki_references(text):
    #remove comments, self-closing references and paired references
    text = re.sub(r"<!--.*?-->", "", text, flags=re.DOTALL)
    text = re.sub(r"<ref[^>]*/>", "", text, flags=re.IGNORECASE)
    text = re.sub(r"<ref[^>]*>.*?</ref>", "", text, flags=re.IGNORECASE | re.DOTALL)
    return text


def clean_wiki_text(text):
    if not text:
        return None

    text = remove_wiki_references(text)

    #keep the visible label from [[Page|label]] or [[Page]]
    links = re.findall(r"\[\[(.*?)\]\]", text)
    for link in links:
        parts = link.split("|")
        label = parts[-1]
        text = text.replace("[[" + link + "]]", label)

    #remove basic formatting and join whitespace
    text = text.replace("'''", "")
    text = text.replace("''", "")
    text = text.replace("{{nbsp}}", " ")
    text = re.sub(r"<[^>]+>", " ", text)
    text = unescape(text)
    text = " ".join(text.split())

    if not text:
        return None
    return text


def wiki_field(text, name):
    #spaces and tabs after = must not cross into the next line
    pattern = r"^\|[ \t]*" + name + r"[ \t]*=[ \t]*(.*)"
    match = re.search(pattern, text, flags=re.MULTILINE | re.IGNORECASE)
    if match:
        return match.group(1).strip()
    return None


def find_year(title, lead):
    #prefer a year in the title, for example Titanic (1997 film)
    title_year = re.search(r"\((\d{4}) .*film\)$", title)
    if title_year:
        return int(title_year.group(1)), "title"

    #otherwise use the first four-digit year in the released line
    released = wiki_field(lead, "released")
    if released:
        release_year = re.search(r"\b\d{4}\b", released)
        if release_year:
            return int(release_year.group()), "released"

    return None, None


def find_plot(text):
    #find a supported plot heading
    heading = re.search(
        r"^== *(Plot|Plot summary|Synopsis) *==", text,
        flags=re.MULTILINE | re.IGNORECASE
    )
    if not heading:
        return None
    section = text[heading.end():]

    #stop at the next level-two heading, keeping level-three subsections
    next_heading = re.search(r"^==[^=]", section, flags=re.MULTILINE)
    if next_heading:
        section = section[:next_heading.start()]
    return clean_wiki_text(section)


def extract_wiki_movies(rows):
    for row in rows:
        #remove references and comments before looking for fields or headings
        text = remove_wiki_references(row.wikitext)

        #look for infobox parameters before the first article section
        infobox = re.search(FILM_PATTERN, text, flags=re.IGNORECASE)
        if not infobox:
            continue
        lead = text[infobox.start():]
        lead = lead.split("\n==", 1)[0]

        #keep financial values as text, without converting currencies
        budget = wiki_field(lead, "budget")
        budget = clean_wiki_text(budget)
        box_office = wiki_field(lead, "gross")
        box_office = clean_wiki_text(box_office)

        year, year_source = find_year(row.wiki_title, lead)
        plot = find_plot(text)

        yield {
            "wiki_page_id": row.wiki_page_id,
            "wiki_title": row.wiki_title,
            "wiki_year": year,
            "wiki_year_source": year_source,
            "plot": plot,
            "budget": budget,
            "box_office": box_office
        }
