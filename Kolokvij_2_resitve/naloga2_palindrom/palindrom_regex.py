import re


LETTER = r"[^\W\d_]"
MAX_LENGTH = 100


def build_palindrome_branch(length: int) -> str:
    half = length // 2
    branch_id = f"g{length}"
    groups = [f"(?P<{branch_id}_{index}>{LETTER})" for index in range(1, half + 1)]
    if length % 2:
        middle = LETTER
    else:
        middle = ""
    backrefs = "".join(
        f"(?P={branch_id}_{index})" for index in range(half, 0, -1)
    )
    return "^" + "".join(groups) + middle + backrefs + "$"


def build_palindrome_pattern(max_length: int = MAX_LENGTH) -> re.Pattern[str]:
    branches = [build_palindrome_branch(length) for length in range(1, max_length + 1)]
    return re.compile("|".join(branches), re.UNICODE | re.IGNORECASE)


PALINDROME_RE = build_palindrome_pattern()


def is_palindrome(word: str) -> bool:
    return bool(PALINDROME_RE.match(word))


def main() -> None:
    test_words = [
        "abba",
        "kajak",
        "oko",
        "python",
        "potop",
        "Anna",
    ]
    for word in test_words:
        print(f"{word}: {is_palindrome(word)}")


if __name__ == "__main__":
    main()
