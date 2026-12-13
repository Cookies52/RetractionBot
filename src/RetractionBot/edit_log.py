"""Write once per paper and notice after a successful page save."""

from datetime import datetime


def log_page_edits(database, domain, page_title, records):
    seen = set()
    for record in records:
        key = (
            record.original_doi or "0",
            record.original_pubmed or "0",
            record.retraction_doi or "0",
            record.retraction_pubmed or "0",
        )
        if key in seen:
            continue
        seen.add(key)
        database.log_retraction_edit(
            datetime.now(),
            domain,
            page_title,
            key[0],
            key[1],
            notice_doi=key[2],
            notice_pmid=key[3],
        )
