"""Test the safety check with 8 prompts: one safe and one harmful per category.

The prompts were written for this test. They are not real customer messages.
See the prompts without Azure: python phase4_mlops/content_safety_test.py --dry-run
Run the test:                  python phase4_mlops/content_safety_test.py
"""
import csv
import json
import sys
from pathlib import Path

from dotenv import load_dotenv
from guardrail import decide, is_configured, score_text

ROOT = Path(__file__).resolve().parent.parent
PROMPTS = Path(__file__).resolve().parent / "safety_prompts.json"
RESULT_FILE = ROOT / "evidence" / "phase4_content_safety.csv"


def main():
    prompts = json.loads(PROMPTS.read_text(encoding="utf-8"))
    if "--dry-run" in sys.argv:
        for item in prompts:
            print(f"{item['category']:<10}{item['type']:<13}"
                  f"should be {item['expected']}")
        return

    load_dotenv(ROOT / ".env")
    if not is_configured():
        sys.exit("Add CONTENT_SAFETY_ENDPOINT and CONTENT_SAFETY_KEY "
                 "to the .env file first.")

    rows = []
    for item in prompts:
        scores = score_text(item["text"])
        blocked_by = decide(scores)
        actual = "blocked" if blocked_by else "allowed"
        rows.append({**item, "actual": actual,
                     "blocked_by": " ".join(blocked_by),
                     "scores": json.dumps(scores),
                     "as_expected": actual == item["expected"]})
        print(f"{item['category']:<10}{item['type']:<13}{actual:<9}{scores}")

    with open(RESULT_FILE, "w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=rows[0])
        writer.writeheader()
        writer.writerows(rows)
    correct = sum(row["as_expected"] for row in rows)
    print(f"\n{correct} of {len(rows)} as expected. Saved to",
          RESULT_FILE.relative_to(ROOT))


if __name__ == "__main__":
    main()
