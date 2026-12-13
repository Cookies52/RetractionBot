"""Build a wiki search from the identifiers in one snapshot row."""

from .db import fold_doi
from .identifiers import is_doi, is_pmid


def search_query(identifier):
    doi, pmid = (
        (part.decode("utf-8") if isinstance(part, bytes) else part or "").strip()
        for part in identifier
    )
    values = []
    if is_doi(doi):
        values.append(fold_doi(doi))
    if is_pmid(pmid):
        values.append(pmid)
    return " OR ".join(f'"{value}"' for value in values)
