"""Safety check: score a text with Azure AI Content Safety, then allow or block.

Azure gives each category a score of 0, 2, 4 or 6. This project blocks from 2.
That is strict on purpose: a product summary never needs harmful content.
"""
import os

BLOCK_FROM = 2


def decide(scores):
    """Return the names of the categories that must be blocked."""
    return [name for name, score in scores.items() if score >= BLOCK_FROM]


def is_configured():
    return bool(os.getenv("CONTENT_SAFETY_ENDPOINT")
                and os.getenv("CONTENT_SAFETY_KEY"))


def score_text(text):
    """Ask Azure for the four scores: Hate, SelfHarm, Sexual and Violence."""
    from azure.ai.contentsafety import ContentSafetyClient
    from azure.ai.contentsafety.models import AnalyzeTextOptions
    from azure.core.credentials import AzureKeyCredential

    client = ContentSafetyClient(
        os.environ["CONTENT_SAFETY_ENDPOINT"],
        AzureKeyCredential(os.environ["CONTENT_SAFETY_KEY"]))
    result = client.analyze_text(AnalyzeTextOptions(text=text))
    return {str(getattr(item.category, "value", item.category)): item.severity
            for item in result.categories_analysis}
