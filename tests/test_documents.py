"""Check published instructions against their owners and local destinations."""
import json
import os
import runpy
import subprocess
from pathlib import Path
from urllib.parse import unquote, urlsplit

import pytest
from bs4 import BeautifulSoup
from github_slugger import GithubSlugger
from markdown_it import MarkdownIt


ROOT = Path(__file__).resolve().parents[1]
HEADINGS = ('h1', 'h2', 'h3', 'h4', 'h5', 'h6')


@pytest.mark.skipif(not (ROOT / '.git').exists(), reason='export lacks the repository file index')
def test_product_document_links():
    """Check tracked Markdown including generated pages and mirrors."""
    tracked = subprocess.check_output(['git', 'ls-files', '-z'], cwd=ROOT)
    paths = {ROOT / os.fsdecode(name) for name in tracked.split(b'\0') if name}
    if Path(__file__).resolve() not in paths:
        raise RuntimeError('expected the document test in the repository index')
    lock = json.loads((ROOT / 'devcontainer-base.lock.json').read_text(encoding='utf-8'))
    upstream = {ROOT / name for name in lock['blobs']}
    pages = {path: document(path) for path in paths if path.suffix == '.md'}
    destinations = dict.fromkeys(path for path in paths if path.is_file())
    destinations.update({path: anchors(page) for path, page in pages.items()})
    assert {path.relative_to(ROOT): errors for path in pages.keys() - upstream
            if (errors := broken_links(path, pages[path], destinations))} == {}


def document(path):
    parser = MarkdownIt('commonmark').enable('table')
    html = parser.render(path.read_text(encoding='utf-8'))
    return BeautifulSoup(html, 'html.parser')


def anchors(page):
    slugger = GithubSlugger()
    headings = {slugger.slug(heading.get_text()) for heading in page.find_all(HEADINGS)}
    identifiers = {element['id'] for element in page.find_all(id=True)}
    return headings | identifiers | {link['name'] for link in page.find_all('a', attrs={'name': True})}


def broken_links(source, page, destinations):
    links = [link['href'] for link in page.find_all('a', href=True)]
    links.extend(image['src'] for image in page.find_all('img', src=True))
    urls = map(urlsplit, links)
    return [url.geturl() for url in urls if not url.scheme and not url.netloc
            and not has_destination(source, url, destinations)]


def has_destination(source, url, destinations):
    target = source
    if url.path:
        target = (source.parent / unquote(url.path)).resolve()
    if target not in destinations:
        return False
    # Only Markdown has a known fragment syntax, even on a page without headings.
    page_anchors = destinations[target]
    return page_anchors is None or not url.fragment or unquote(url.fragment) in page_anchors


def test_documents_match_definitions():
    renderer = runpy.run_path(str(ROOT / 'scripts/render_docs.py'))
    expected = renderer['rendered_documents']()
    assert {path.name: path.read_text(encoding='utf-8') for path in expected} == {
        path.name: content for path, content in expected.items()
    }


def test_git_filter_notices_follow_runtime_text(monkeypatch):
    from polyagent_channels import codex_git

    renderer = runpy.run_path(str(ROOT / 'scripts/render_docs.py'))
    names = ('LOCAL_FILTER', 'VISIBLE', 'FOREIGN_FILTER', 'TRACKED_ATTRIBUTES', 'TRACKED_IGNORE',
             'INDEX_REGISTRATION', 'LEGACY_REWRITE')
    replacements = {name: f'notice from {name}' for name in names}
    for name, value in replacements.items():
        monkeypatch.setattr(codex_git, name, value)
    reference = renderer['rendered_documents']()[ROOT / 'REFERENCE.md']
    assert {name for name, value in replacements.items() if value in reference} == set(names)
