import re
from pathlib import Path


INPUT_FILE = Path("bibliografija.txt")
OUTPUT_FILE = Path("sorted.txt")
ENTRY_PATTERN = re.compile(
    r"^(?P<author>.+?)\s+\((?P<year>\d{4})\)\.\s+(?P<title>.+)$",
    re.MULTILINE,
)


def load_entries(text: str) -> list[tuple[int, str]]:
    entries = []
    for match in ENTRY_PATTERN.finditer(text):
        year = int(match.group("year"))
        full_entry = match.group(0)
        entries.append((year, full_entry))
    return entries


def sort_entries(entries: list[tuple[int, str]]) -> list[str]:
    return [entry for _, entry in sorted(entries, key=lambda item: item[0])]


def main() -> None:
    text = INPUT_FILE.read_text(encoding="utf-8")
    entries = load_entries(text)
    sorted_entries = sort_entries(entries)
    OUTPUT_FILE.write_text("\n".join(sorted_entries) + "\n", encoding="utf-8")
    print(f"Sortiranih vnosov: {len(sorted_entries)}")
    print(f"Datoteka '{OUTPUT_FILE}' je bila ustvarjena.")


if __name__ == "__main__":
    main()
