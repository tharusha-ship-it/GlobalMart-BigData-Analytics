"""Tests for the prompt, the JSON shape and the grounding rules (4.2, 4.3).

They use made-up model answers, so they need no Azure account and no key.
"""
import json

import pytest
from llm_inference import (build_evidence, build_messages, check_answer,
                           find_numbers)


@pytest.fixture
def evidence():
    return build_evidence("Sony", "Headphones")


@pytest.fixture
def good_answer(evidence):
    totals = evidence["totals"]
    return {
        "key_findings": [
            f"The average price is {totals['average_price']:,}.",
            f"{totals['intends_to_buy_count']} of 10 customers intend to buy.",
        ],
        "evidence_fields": ["average_price", "intends_to_buy_count"],
        "recommended_action": "Review the products with low satisfaction.",
    }


def problems_with(answer, evidence):
    return " ".join(check_answer(json.dumps(answer), evidence))


def test_evidence_has_10_matching_records(evidence):
    records = evidence["records"]
    assert len(records) == 10
    assert {(r["brand"], r["category"]) for r in records} == {
        ("Sony", "Headphones")}


def test_unknown_group_is_rejected():
    with pytest.raises(ValueError):
        build_evidence("Unknown", "Headphones")


def test_prompt_has_the_rules_and_the_data(evidence):
    system, user = build_messages(evidence)
    assert "Use only the evidence" in system["content"]
    assert "Never invent" in system["content"]
    assert all(r["product_id"] in user["content"] for r in evidence["records"])


def test_good_answer_passes(good_answer, evidence):
    assert check_answer(json.dumps(good_answer), evidence) == []


def test_text_that_is_not_json_fails(evidence):
    assert check_answer("Sales look good!", evidence)


@pytest.mark.parametrize(
    "field", ["key_findings", "evidence_fields", "recommended_action"])
def test_missing_field_fails(field, good_answer, evidence):
    del good_answer[field]
    assert "Wrong format" in problems_with(good_answer, evidence)


def test_unknown_evidence_field_fails(good_answer, evidence):
    good_answer["evidence_fields"] = ["customer_reviews"]
    assert "Wrong format" in problems_with(good_answer, evidence)


def test_invented_number_fails(good_answer, evidence):
    good_answer["key_findings"][0] = "Sales rose by 87.31 percent."
    assert "87.31" in problems_with(good_answer, evidence)


def test_invented_quotation_fails(good_answer, evidence):
    good_answer["key_findings"][0] = 'One customer said "great sound".'
    assert "quotation" in problems_with(good_answer, evidence)


def test_invented_currency_fails(good_answer, evidence):
    price = evidence["totals"]["average_price"]
    good_answer["key_findings"][0] = f"The average price is ${price}."
    assert "currency" in problems_with(good_answer, evidence)


def test_find_numbers_reads_commas():
    assert find_numbers("1,250.50 and 10") == {1250.5, 10.0}
