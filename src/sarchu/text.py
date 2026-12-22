"""Version 1 of the text projection. Rebuild projections on normalization changes."""

import re
import unicodedata

FOLD = str.maketrans("يك٠١٢٣٤٥٦٧٨٩۰۱۲۳۴۵۶۷۸۹", "یک01234567890123456789", "ـ\u200e\u200f")
MARKS = re.compile(r"[\u064b-\u065f\u0670]")
TECH = re.compile(r"(?<!\w)(c\+\+|c#|\.net)(?!\w)")
WORD = re.compile(r"[^\W_]+")
TECH_MAP = {"c++": "cplusplus", "c#": "csharp", ".net": "dotnet"}


def normalize(text: str) -> str:
    text = unicodedata.normalize("NFKC", text).casefold().translate(FOLD)
    text = MARKS.sub("", text)
    text = TECH.sub(lambda m: TECH_MAP[m[0]], text)
    text = re.sub(r"\b(ن?می)[ \u200c]+(?=[آ-ی])", r"\1", text)
    return " ".join(WORD.findall(text.replace("\u200c", " ")))
