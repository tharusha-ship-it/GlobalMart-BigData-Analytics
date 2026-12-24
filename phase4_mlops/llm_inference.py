"""Summarise 10 product records with a language model, then check the answer.

See the prompt without Azure:  python phase4_mlops/llm_inference.py --dry-run
Run it with Azure:             python phase4_mlops/llm_inference.py
Choose another group:          add  --brand Apple --category Laptops
"""
import argparse
import csv
import json
import os
import re
import sys
from pathlib import Path

import jsonschema
from dotenv import load_dotenv
from guardrail import decide, is_configured, score_text

ROOT = Path(__file__).resolve().parent.parent
SILVER_CSV = ROOT / "phase3_serving" / "data" / "silver_for_adx.csv"
PROMPT_FILE = Path(__file__).resolve().parent / "system_prompt.txt"
RESULT_FILE = ROOT / "evidence" / "phase4_llm_output.json"
RECORDS = 10
ATTEMPTS = 2

FIELDS = ["product_id", "category", "brand", "price", "satisfaction",
          "intends_to_buy", "summary_context", "average_price",
          "lowest_price", "highest_price", "average_satisfaction",
          "low_satisfaction_count", "intends_to_buy_count"]

# The exact shape the answer must have.
SCHEMA = {
    "type": "object",
    "properties": {
        "key_findings": {"type": "array", "items": {"type": "string"}},
        "evidence_fields": {"type": "array",
                            "items": {"type": "string", "enum": FIELDS}},
        "recommended_action": {"type": "string"},
    },
    "required": ["key_findings", "evidence_fields", "recommended_action"],
    "additionalProperties": False,
}


def build_evidence(brand, category):
    """Take the first 10 matching products and calculate their totals."""
    with open(SILVER_CSV, newline="", encoding="utf-8") as file:
        rows = [row for row in csv.DictReader(file)
                if row["brand"] == brand and row["category"] == category]
    if len(rows) < RECORDS:
        raise ValueError(f"Fewer than {RECORDS} records for {brand} {category}")

    records = [
        {
            "product_id": row["product_id"],
            "category": row["category"],
            "brand": row["brand"],
            "price": round(float(row["primary_metric"]), 2),
            "satisfaction": int(float(row["secondary_metric"])),
            "intends_to_buy": row["target_label"] == "1",
            "summary_context": row["summary_context"],
        }
        for row in rows[:RECORDS]
    ]
    prices = [record["price"] for record in records]
    scores = [record["satisfaction"] for record in records]
    return {
        "notes": "Satisfaction is from 1 to 5. Low means 2 or less. "
                 "The price currency is not stated.",
        "record_count": RECORDS,
        "totals": {
            "average_price": round(sum(prices) / RECORDS, 2),
            "lowest_price": min(prices),
            "highest_price": max(prices),
            "average_satisfaction": round(sum(scores) / RECORDS, 2),
            "low_satisfaction_count": sum(score <= 2 for score in scores),
            "intends_to_buy_count": sum(record["intends_to_buy"]
                                        for record in records),
        },
        "records": records,
    }


def build_messages(evidence):
    """Keep the rules (system) separate from the data (user)."""
    return [
        {"role": "system", "content": PROMPT_FILE.read_text(encoding="utf-8")},
        {"role": "user", "content": "Summarise this evidence:\n"
                                    + json.dumps(evidence, indent=1)},
    ]


def find_numbers(text):
    """Return every number in a text, so 1,250.50 becomes 1250.5."""
    return {float(number.replace(",", ""))
            for number in re.findall(r"\d+(?:,\d{3})*(?:\.\d+)?", text)}


def check_answer(text, evidence):
    """Return a list of problems. An empty list means the answer passed.

    This proves that each number exists in the evidence. It cannot prove that
    the sentence around the number is right, so a person must still read it.
    """
    try:
        answer = json.loads(text)
        jsonschema.validate(answer, SCHEMA)
    except (ValueError, TypeError, jsonschema.ValidationError) as error:
        return [f"Wrong format: {str(error).splitlines()[0]}"]

    problems = []
    if not 2 <= len(answer["key_findings"]) <= 4:
        problems.append("key_findings must have 2 to 4 sentences")
    if not answer["evidence_fields"]:
        problems.append("evidence_fields is empty")
    if not answer["recommended_action"].strip():
        problems.append("recommended_action is empty")

    words = " ".join(answer["key_findings"] + [answer["recommended_action"]])
    invented = find_numbers(words) - find_numbers(json.dumps(evidence))
    if invented:
        problems.append(f"Numbers not in the evidence: {sorted(invented)}")
    if re.search(r'["\u201c\u201d]', words):
        problems.append("Contains a quotation")
    if re.search(r"[$\u00a3\u20ac]", words):
        problems.append("Adds a currency that the source does not state")
    return problems


def check_safety(text):
    """Return the safety result, or stop if the text is harmful."""
    if not is_configured():
        return "not checked (Content Safety is not set up)"
    blocked_by = decide(score_text(text))
    if blocked_by:
        sys.exit(f"Blocked by the safety check: {', '.join(blocked_by)}")
    return "allowed"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--brand", default="Sony")
    parser.add_argument("--category", default="Headphones")
    parser.add_argument("--dry-run", action="store_true",
                        help="print the prompt without using Azure")
    args = parser.parse_args()

    evidence = build_evidence(args.brand, args.category)
    messages = build_messages(evidence)
    if args.dry_run:
        for message in messages:
            print(f"--- {message['role']} ---\n{message['content']}\n")
        return

    load_dotenv(ROOT / ".env")
    names = ["FOUNDRY_ENDPOINT", "FOUNDRY_API_KEY", "FOUNDRY_DEPLOYMENT"]
    missing = [name for name in names if not os.getenv(name)]
    if missing:
        sys.exit(f"Add these to the .env file first: {', '.join(missing)}")

    from openai import OpenAI
    client = OpenAI(
        base_url=os.environ["FOUNDRY_ENDPOINT"].rstrip("/") + "/openai/v1/",
        api_key=os.environ["FOUNDRY_API_KEY"])

    input_safety = check_safety(messages[1]["content"])
    for attempt in range(1, ATTEMPTS + 1):
        response = client.chat.completions.create(
            model=os.environ["FOUNDRY_DEPLOYMENT"],
            messages=messages,
            max_completion_tokens=3000,
            response_format={"type": "json_schema", "json_schema": {
                "name": "product_summary", "strict": True, "schema": SCHEMA}})
        text = response.choices[0].message.content or ""
        problems = check_answer(text, evidence)
        if not problems:
            break
        print(f"Attempt {attempt} rejected:", "; ".join(problems))
        # Tell the model what was wrong, then let it try again.
        messages += [{"role": "assistant", "content": text},
                     {"role": "user", "content": "Fix these problems: "
                                                 + "; ".join(problems)}]
    else:
        sys.exit("No answer passed the checks, so nothing was saved.")

    result = {
        "model": response.model,
        "group": f"{args.brand} {args.category}",
        "attempts": attempt,
        "input_safety": input_safety,
        "output_safety": check_safety(text),
        "tokens_in": response.usage.prompt_tokens,
        "tokens_out": response.usage.completion_tokens,
        "answer": json.loads(text),
        "evidence": evidence,
    }
    RESULT_FILE.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result["answer"], indent=2))
    print("\nPassed all checks. Saved to", RESULT_FILE.relative_to(ROOT))


if __name__ == "__main__":
    main()
