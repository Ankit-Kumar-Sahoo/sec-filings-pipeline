"""Build config/companies.csv: the S&P 500 companies in scope, with 10-digit CIKs."""
from io import StringIO
from pathlib import Path

import pandas as pd
import requests

URL = "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies"
OUT = Path(__file__).parent / "companies.csv"

html = requests.get(URL, headers={"User-Agent": "Mozilla/5.0 (course project)"}, timeout=30).text
table = pd.read_html(StringIO(html), attrs={"id": "constituents"})[0]

companies = pd.DataFrame({
    "cik": table["CIK"].astype(int).astype(str).str.zfill(10),
    "ticker": table["Symbol"],
    "company_name": table["Security"],
    "gics_sector": table["GICS Sector"],
}).drop_duplicates(subset="cik")   # some companies have two share classes

companies.sort_values("cik").to_csv(OUT, index=False)
print(f"Wrote {len(companies)} companies to {OUT}")
print(companies.head())