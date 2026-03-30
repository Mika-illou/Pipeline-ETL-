import pytest
from unittest.mock import MagicMock, patch
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from extractors.scraper import BooksScraper, RATING_MAP


HTML_BOOK_LIST = """
<html><body>
  <ol class="row">
    <article class="product_pod">
      <div class="image_container">
        <a href="catalogue/a-light-in-the-attic_1000/index.html">
          <img src="../media/cache/2c/da/2cdad67c44b002e7abb0.jpg"
               alt="A Light in the Attic" class="thumbnail">
        </a>
      </div>
      <p class="star-rating Three"></p>
      <h3><a href="catalogue/a-light-in-the-attic_1000/index.html"
             title="A Light in the Attic">A Light in the Attic</a></h3>
      <div class="product_price">
        <p class="price_color">£51.77</p>
        <p class="availability">In stock</p>
      </div>
    </article>
  </ol>
  <!-- Pas de bouton "next" → fin de pagination -->
</body></html>
"""

HTML_BOOK_DETAIL = """
<html><body>
  <ul class="breadcrumb">
    <li><a href="/">Home</a></li>
    <li><a href="/catalogue/category/books_1/">Books</a></li>
    <li><a href="/catalogue/category/books/poetry_23/">Poetry</a></li>
    <li>A Light in the Attic</li>
  </ul>
  <div id="product_description"></div>
  <p>It's hard to imagine a world without A Light in the Attic.</p>
</body></html>
"""


class TestRatingMap:
    def test_all_ratings_present(self):
        assert set(RATING_MAP.keys()) == {"One", "Two", "Three", "Four", "Five"}

    def test_rating_values(self):
        assert RATING_MAP["One"]  == 1
        assert RATING_MAP["Five"] == 5

    def test_unknown_rating_defaults_zero(self):
        assert RATING_MAP.get("Six", 0) == 0


class TestBooksScraper:

    def setup_method(self):
        self.scraper = BooksScraper(
            base_url="https://books.toscrape.com/",
            max_pages=1,
            delay=0.0
        )

    @patch("extractors.scraper.requests.Session")
    def test_get_soup_success(self, mock_session_cls):
        mock_response = MagicMock()
        mock_response.text = "<html><body>OK</body></html>"
        mock_response.raise_for_status = MagicMock()
        mock_session_cls.return_value.get.return_value = mock_response

        scraper  = BooksScraper()
        soup     = scraper._get_soup("https://books.toscrape.com/")
        assert soup is not None
        assert soup.find("body") is not None

    @patch("extractors.scraper.requests.Session")
    def test_get_soup_network_error_returns_none(self, mock_session_cls):
        import requests as req
        mock_session_cls.return_value.get.side_effect = req.exceptions.ConnectionError("timeout")

        scraper = BooksScraper()
        soup    = scraper._get_soup("https://unreachable.invalid/")
        assert soup is None

    def test_parse_detail_returns_dict(self):
        from bs4 import BeautifulSoup
        soup     = BeautifulSoup(HTML_BOOK_DETAIL, "html.parser")
        desc_tag = soup.select_one("#product_description + p")
        crumbs   = soup.select("ul.breadcrumb li")

        description = desc_tag.get_text(strip=True) if desc_tag else ""
        category    = crumbs[2].get_text(strip=True) if len(crumbs) >= 3 else "Unknown"

        assert "Light" in description
        assert category == "Poetry"

    def test_scraper_max_pages_respected(self):
        scraper = BooksScraper(max_pages=3)
        assert scraper.max_pages == 3

    @patch.object(BooksScraper, "_get_soup")
    @patch.object(BooksScraper, "_parse_book_detail")
    def test_scrape_returns_list_of_dicts(self, mock_detail, mock_soup):
        from bs4 import BeautifulSoup
        mock_soup.return_value   = BeautifulSoup(HTML_BOOK_LIST, "html.parser")
        mock_detail.return_value = {"description": "Test desc", "category": "Poetry"}

        books = self.scraper.scrape()

        assert isinstance(books, list)
        assert len(books) == 1
        assert books[0]["title"] == "A Light in the Attic"
        assert books[0]["price"] == 51.77
        assert books[0]["rating"] == 3

    @patch.object(BooksScraper, "_get_soup")
    def test_scrape_handles_none_soup(self, mock_soup):
        mock_soup.return_value = None
        books = self.scraper.scrape()
        assert books == []

    def test_book_has_required_fields(self):
        from extractors.scraper import Book
        book = Book(
            title="Test", price=9.99, rating=4,
            availability="In stock", image_url="http://img.test",
            category="Fiction", description="Desc", product_url="http://url.test"
        )
        assert book.source == "books_toscrape"
        assert book.title  == "Test"
