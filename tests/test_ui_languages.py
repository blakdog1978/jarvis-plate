"""Regression tests for the three UI locales (no running Home Assistant required)."""
import json
import sys
import unittest
from html.parser import HTMLParser
from pathlib import Path

APP = Path(__file__).resolve().parents[1] / "jarvis_plate" / "app"
sys.path.insert(0, str(APP))
from i18n import LANGUAGES, TOKEN, render_ui


class Markup(HTMLParser):
    def __init__(self, source):
        super().__init__()
        self.contract = []
        self.lang = None
        self.feed(source)

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "html":
            self.lang = attrs.get("lang")
        self.contract.append((tag, tuple((key, attrs.get(key)) for key in
            ("id", "value", "name", "data-t", "onclick", "onchange", "type", "list"))))


class LanguagesTest(unittest.TestCase):
    def test_dictionary_complete(self):
        static = APP / "static"
        labels = json.loads((static / "translations.json").read_text(encoding="utf-8"))
        keys = {key for _, key in TOKEN.findall((static / "index.html").read_text(encoding="utf-8"))}
        self.assertEqual(keys, set(labels))
        for key in keys:
            for lang in LANGUAGES:
                self.assertTrue(labels[key][lang], (key, lang))

    def test_labels_and_markup_contract(self):
        italian = Markup(render_ui("it"))
        for lang, overview, settings, save in [
            ("it", "Panoramica", "Impostazioni", "Salva"),
            ("en", "Overview", "Settings", "Save"),
            ("de", "Übersicht", "Einstellungen", "Speichern"),
        ]:
            with self.subTest(lang=lang):
                page = render_ui(lang)
                self.assertNotIn("[[", page)
                self.assertIn(f'class="on">{overview}</button>', page)
                self.assertIn(f'>{settings}</button>', page)
                self.assertIn(f'>{save}</button>', page)
                self.assertIn('value="local"', page)
                markup = Markup(page)
                self.assertEqual(markup.lang, lang)
                self.assertEqual(markup.contract, italian.contract)

    def test_unknown_language(self):
        self.assertEqual(render_ui("unknown"), render_ui("it"))
        self.assertEqual(render_ui("<script>"), render_ui("it"))


if __name__ == "__main__":
    unittest.main()
