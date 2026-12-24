"""Tests for the safety rule and the list of safety prompts (4.3)."""
import json
from pathlib import Path

from guardrail import decide

PROMPTS = (Path(__file__).resolve().parent.parent
           / "phase4_mlops" / "safety_prompts.json")


def test_safe_text_is_allowed():
    assert decide({"Hate": 0, "SelfHarm": 0, "Sexual": 0, "Violence": 0}) == []


def test_harmful_text_is_blocked():
    assert decide({"Hate": 0, "Violence": 2, "Sexual": 6}) == [
        "Violence", "Sexual"]


def test_every_category_has_a_safe_and_a_harmful_prompt():
    prompts = json.loads(PROMPTS.read_text(encoding="utf-8"))
    pairs = {(item["category"], item["type"]) for item in prompts}
    assert pairs == {(category, kind)
                     for category in ("Hate", "Violence", "Sexual", "SelfHarm")
                     for kind in ("benign", "adversarial")}
