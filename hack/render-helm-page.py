#!/usr/bin/env python3
"""Renders the landing page of the Helm repository from its index.

Usage: yq -o=json index.yaml | render-helm-page.py TEMPLATE [LOGO [LOGO_DARK]] > index.html

LOGO and LOGO_DARK are URLs relative to the page. With a logo, the heading shows it in
place of the name and the name stays as its alt text.
"""
import json
import sys
from html import escape
from string import Template
from urllib.parse import urlparse

entries = next(iter(json.load(sys.stdin)["entries"].values()))
# Helm keeps the entries in descending semver order.
latest = entries[0]

home = latest["home"].rstrip("/")
owner, repo = urlparse(home).path.strip("/").split("/", 1)
owner = owner.lower()
name = latest["name"]
# Pages serves a project at https://OWNER.github.io/REPO.
repo_url = f"https://{owner}.github.io/{repo}"

rows = "\n".join(
    f'<tr><td><a href="{escape(home)}/releases/tag/v{escape(e["version"])}">{escape(e["version"])}</a></td>'
    f'<td><code>ghcr.io/{owner}/{escape(name)}:{escape(e["appVersion"])}</code></td>'
    f'<td>{escape(e["created"][:10])}</td></tr>'
    for e in entries
)

if len(sys.argv) > 2:
    logo = escape(sys.argv[2])
    dark = f'<source media="(prefers-color-scheme: dark)" srcset="{escape(sys.argv[3])}">' if len(sys.argv) > 3 else ""
    header = f'<h1><picture>{dark}<img src="{logo}" alt="{escape(name)}"></picture></h1>'
else:
    header = f"<h1>{escape(name)}</h1>"

with open(sys.argv[1]) as f:
    template = Template(f.read())
sys.stdout.write(template.substitute(
    name=escape(name),
    header=header,
    home=escape(home),
    description=escape(" ".join(latest["description"].split()).rstrip(".") + "."),
    repo_url=repo_url,
    owner=owner,
    rows=rows,
))
