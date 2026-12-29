"""Exercise the pipeline on local inputs without fetching a site."""

from pathlib import Path
from urllib.parse import quote

from bs4 import BeautifulSoup

from scripts.convert_html_to_md import convert_single_file, extract_comments
from scripts.detect_duplicates import content_hash
from scripts.wp_content_updater import url_to_filename

ARTICLE = Path(__file__).parent / "fixtures" / "notes.html"


def test_duplicate_comparison_uses_visible_text():
    simple = "<article>Early summer by the river.</article>"
    decorated = """
    <nav>Index</nav><article>EARLY  <em>summer</em>
    by the river.</article><footer>Published yesterday</footer>
    """
    assert content_hash(simple) == content_hash(decorated)
    assert content_hash(simple) != content_hash(simple.replace("summer", "spring"))


def test_nested_comments_keep_their_own_author_and_reply_target():
    soup = BeautifulSoup(ARTICLE.read_text(encoding="utf-8"), "html.parser")
    parent, reply = extract_comments(soup)
    assert parent["author"] == "Alex"
    assert parent["text"] == "Which river?"
    assert parent["depth"] == 1
    assert not parent["is_site_team"]
    assert reply["author"] == "Sam"
    assert reply["text"] == "The Avon."
    assert reply["depth"] == 2
    assert reply["reply_to"] == "Alex"
    assert reply["is_site_team"]


def test_filename_decodes_hebrew_and_replaces_windows_reserved_characters():
    slug = quote('שלום:"עולם"?*|<>')
    url = f"https://example.org/posts/{slug}/?page=2#discussion"
    assert url_to_filename(url) == "posts_שלום_עולם.html"


def test_long_slugs_with_a_shared_prefix_remain_distinct():
    prefix = "https://example.org/" + "a" * 200
    name = url_to_filename(prefix + "b")
    assert len(name) <= 180
    assert name.endswith(".html")
    assert name == url_to_filename(prefix + "b")
    assert name != url_to_filename(prefix + "c")


def test_convert_post_with_threaded_comments():
    markdown, count = convert_single_file(ARTICLE)
    assert 'title: "Field notes"' in markdown
    assert "source: https://example.org/notes/" in markdown
    assert "Early summer by the river." in markdown
    assert "Share this page" not in markdown
    assert "## Comments" in markdown
    assert markdown.index("Which river?") < markdown.index("The Avon.")
    assert "  **[Site Team] Sam** (reply to Alex)" in markdown.splitlines()
    assert count == len(markdown.split())


def test_empty_page_is_skipped(tmp_path):
    page = tmp_path / "empty.html"
    page.write_text("<nav>No article</nav>", encoding="utf-8")
    assert convert_single_file(page) == (None, "empty")
