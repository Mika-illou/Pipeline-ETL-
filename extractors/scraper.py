import logging
import time
from dataclasses import asdict, dataclass
from typing import Optional
from urllib.parse import urljoin

import requests
from bs4 import BeautifulSoup

logger = logging.getLogger(__name__)


RATING_MAP = {
    "One": 1, "Two": 2, "Three": 3, "Four": 4, "Five": 5
}


@dataclass
class Book:
    title: str
    price: float
    rating: int
    availability: str
    image_url: str
    category: str
    description: str
    product_url: str
    source: str = "books_toscrape"


class BooksScraper:
    """Scrappe books.toscrape.com page par page."""

    def __init__(self, base_url: str = "https://books.toscrape.com/",
                 max_pages: int = 5, delay: float = 1.0):
        self.base_url  = base_url
        self.max_pages = max_pages
        self.delay     = delay
        self.session   = requests.Session()
        self.session.headers.update({
            "User-Agent": "Mozilla/5.0 (ETL-Pipeline/1.0; educational project)"
        })

    def _get_soup(self, url: str) -> Optional[BeautifulSoup]:
        
        try:
            response = self.session.get(url, timeout=10)
            response.raise_for_status()
            return BeautifulSoup(response.text, "html.parser")
        except requests.RequestException as e:
            logger.error(f"Erreur lors de la requête GET {url} : {e}")
            return None

    def _parse_book_detail(self, book_url: str) -> dict:
        soup = self._get_soup(book_url)
        if not soup:
            return {"description": "", "category": "Unknown"}

        desc_tag = soup.select_one("#product_description + p")
        description = desc_tag.get_text(strip=True) if desc_tag else ""

        breadcrumb = soup.select("ul.breadcrumb li")
        category = breadcrumb[2].get_text(strip=True) if len(breadcrumb) >= 3 else "Unknown"

        return {"description": description, "category": category}

    def _parse_book_card(self, article, page_url: str) -> Optional[Book]:
        try:
            
            title = article.select_one("h3 a")["title"]

            price_text = article.select_one("p.price_color").get_text(strip=True)
            price = float(price_text.replace("£", "").replace("Â", "").strip())

            rating_class = article.select_one("p.star-rating")["class"][1]
            rating = RATING_MAP.get(rating_class, 0)

            availability = article.select_one("p.availability").get_text(strip=True)

            img_src = article.select_one("img")["src"]
            image_url = urljoin(self.base_url, img_src.replace("../", ""))

            relative_url = article.select_one("h3 a")["href"]
            product_url  = urljoin(page_url, relative_url)

            time.sleep(self.delay * 0.3)  
            detail = self._parse_book_detail(product_url)

            return Book(
                title=title,
                price=price,
                rating=rating,
                availability=availability,
                image_url=image_url,
                category=detail["category"],
                description=detail["description"],
                product_url=product_url,
            )

        except Exception as e:
            logger.warning(f"Impossible de parser un livre : {e}")
            return None

    def scrape(self) -> list[dict]:
        books = []
        current_url = self.base_url
        page_num    = 0

        while current_url and page_num < self.max_pages:
            page_num += 1
            logger.info(f"Scraping page {page_num} : {current_url}")

            soup = self._get_soup(current_url)
            if not soup:
                logger.error(f"Impossible de charger la page {page_num}, arrêt du scraping.")
                break

            articles = soup.select("article.product_pod")
            logger.info(f"  → {len(articles)} livres trouvés sur cette page")

            for article in articles:
                book = self._parse_book_card(article, current_url)
                if book:
                    books.append(asdict(book))

            next_btn = soup.select_one("li.next a")
            if next_btn:
                next_href   = next_btn["href"]
                current_url = urljoin(current_url, next_href)
                time.sleep(self.delay)
            else:
                current_url = None

        logger.info(f"Scraping terminé : {len(books)} livres collectés")
        return books


def extract_books(base_url: str = "https://books.toscrape.com/",
                  max_pages: int = 5) -> list[dict]:
    """Point d'entrée principal pour le DAG Airflow."""
    scraper = BooksScraper(base_url=base_url, max_pages=max_pages)
    return scraper.scrape()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(message)s")
    data = extract_books(max_pages=2)
    print(f"\n {len(data)} livres extraits")
    if data:
        print("Exemple :", data[0])
