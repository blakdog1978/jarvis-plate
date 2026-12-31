"""Render explicitly marked UI labels without modifying API values or user data."""
import html
import json
import re
from pathlib import Path

STATIC_DIR = Path(__file__).parent / "static"
LANGUAGES = ("it", "en", "de")
TOKEN = re.compile(r"\[\[(h|j):([a-z0-9_]+)\]\]")


def render_ui(lang: str = "it") -> str:
    if lang not in LANGUAGES:
        lang = "it"
    messages = json.loads((STATIC_DIR / "translations.json").read_text(encoding="utf-8"))
    template = (STATIC_DIR / "index.html").read_text(encoding="utf-8")

    def translate(match: re.Match) -> str:
        context, key = match.groups()
        entry = messages[key]
        text = entry.get(lang) or entry["it"]
        if context == "j":
            # A complete JavaScript string literal (including quotes).
            return json.dumps(text, ensure_ascii=False).replace("<", "\\u003c").replace(">", "\\u003e").replace("&", "\\u0026")
        # HTML text/attribute, including HTML fragments within JavaScript strings.
        return html.escape(text, quote=True).replace("\\", "&#92;").replace("`", "&#96;").replace("$", "&#36;")

    return TOKEN.sub(translate, template.replace("[[lang]]", lang))
