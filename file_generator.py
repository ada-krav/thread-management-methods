import os
import random
from pathlib import Path

OUTPUT_DIR = Path("html_dataset")
OUTPUT_DIR.mkdir(exist_ok=True)

TAGS = [
    "div",
    "span",
    "p",
    "section",
    "article",
    "header",
    "footer",
    "nav",
    "ul",
    "li",
    "table",
    "tr",
    "td",
    "h1",
    "h2",
    "h3",
]

WORDS = ["lorem", "ipsum", "dolor", "sit", "amet", "consectetur", "adipiscing", "elit"]


def text():
    return " ".join(random.choices(WORDS, k=random.randint(5, 50)))


def random_element(depth):

    if depth <= 0:
        return text()

    tag = random.choice(TAGS)

    children = []

    for _ in range(random.randint(1, 6)):
        children.append(random_element(depth - 1))

    return f"<{tag}>" + "".join(children) + f"</{tag}>"


for i in range(1000):
    depth = random.randint(2, 6)

    html = f"""
<html>
<head>
<title>Document {i}</title>
</head>
<body>
{random_element(depth)}
</body>
</html>
"""

    with open(OUTPUT_DIR / f"doc_{i}.html", "w", encoding="utf-8") as f:
        f.write(html)

print("Generated 1000 files.")
