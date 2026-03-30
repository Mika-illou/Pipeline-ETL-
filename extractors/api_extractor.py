
import logging
import time
from typing import Optional

import requests

logger = logging.getLogger(__name__)

BASE_URL   = "https://openlibrary.org"
SUBJECTS   = ["mystery", "fantasy", "romance", "science_fiction", "biography", "history"]
LIMIT_PER_SUBJECT = 20  

class OpenLibraryExtractor:
    """Extrait des données livres via l'API Open Library."""

    def __init__(self, base_url: str = BASE_URL, delay: float = 0.5):
        self.base_url = base_url
        self.delay    = delay
        self.session  = requests.Session()
        self.session.headers.update({
            "Accept": "application/json",
            "User-Agent": "ETL-Pipeline/1.0 (educational; contact: admin@etl.local)"
        })

    def _get_json(self, url: str, params: dict = None) -> Optional[dict]:
        """Effectue une requête GET et retourne le JSON."""
        try:
            response = self.session.get(url, params=params, timeout=15)
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            logger.error(f"Erreur API Open Library [{url}] : {e}")
            return None
        except ValueError as e:
            logger.error(f"JSON invalide depuis [{url}] : {e}")
            return None

    def fetch_books_by_subject(self, subject: str, limit: int = LIMIT_PER_SUBJECT) -> list[dict]:
        """
        Récupère les livres d'un sujet donné.
        Endpoint : /subjects/{subject}.json
        """
        url  = f"{self.base_url}/subjects/{subject}.json"
        data = self._get_json(url, params={"limit": limit})

        if not data or "works" not in data:
            logger.warning(f"Aucun résultat pour le sujet '{subject}'")
            return []

        books = []
        for work in data.get("works", []):
            try:
                # Auteurs
                authors = [a.get("name", "Unknown") for a in work.get("authors", [])]

                book = {
                    "ol_key":        work.get("key", ""),
                    "title":         work.get("title", ""),
                    "authors":       ", ".join(authors) if authors else "Unknown",
                    "first_publish_year": work.get("first_publish_year"),
                    "subject":       subject,
                    "cover_id":      work.get("cover_id"),
                    "cover_url":     f"https://covers.openlibrary.org/b/id/{work['cover_id']}-M.jpg"
                                     if work.get("cover_id") else None,
                    "edition_count": work.get("edition_count", 0),
                    "has_fulltext":  work.get("has_fulltext", False),
                    "source":        "open_library_api"
                }
                books.append(book)

            except Exception as e:
                logger.warning(f"Erreur parsing work dans sujet '{subject}' : {e}")
                continue

        logger.info(f"  Sujet '{subject}' : {len(books)} livres récupérés")
        return books

    def fetch_book_details(self, ol_key: str) -> Optional[dict]:
        
        
        if not ol_key:
            return None

        url  = f"{self.base_url}{ol_key}.json"
        data = self._get_json(url)

        if not data:
            return None

        description = data.get("description", "")
        if isinstance(description, dict):
            description = description.get("value", "")

        return {
            "description":  str(description)[:500] if description else "",
            "subjects":     ", ".join(data.get("subjects", [])[:5]),
            "subject_places": ", ".join(data.get("subject_places", [])[:3]),
        }

    def extract(self, subjects: list[str] = None, limit_per_subject: int = LIMIT_PER_SUBJECT,
                enrich_details: bool = False) -> list[dict]:
        

        subjects = subjects or SUBJECTS
        all_books = []

        for subject in subjects:
            logger.info(f"Extraction sujet : {subject}")
            books = self.fetch_books_by_subject(subject, limit=limit_per_subject)

            if enrich_details:
                for book in books:
                    details = self.fetch_book_details(book["ol_key"])
                    if details:
                        book.update(details)
                    time.sleep(self.delay)

            all_books.extend(books)
            time.sleep(self.delay)

        logger.info(f"Open Library : {len(all_books)} livres extraits au total")
        return all_books


def extract_open_library(subjects: list[str] = None, limit_per_subject: int = 20) -> list[dict]:
    """Point d'entrée pour le DAG Airflow."""
    extractor = OpenLibraryExtractor()
    return extractor.extract(subjects=subjects, limit_per_subject=limit_per_subject)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(message)s")

    data = extract_open_library(subjects=["mystery", "fantasy"], limit_per_subject=5)
    print(f"\n {len(data)} livres extraits depuis Open Library")
    if data:
        print("Exemple :", data[0])
