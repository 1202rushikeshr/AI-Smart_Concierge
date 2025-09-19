
import os
import boto3

ENABLE_TRANSLATE = os.getenv("ENABLE_TRANSLATE","false").lower() in ("1","true","yes")
AWS_REGION = os.getenv("AWS_REGION","us-east-1")
OPERATING_LANG = os.getenv("OPERATING_LANG","en")

def _client():
    return boto3.client("translate", region_name=AWS_REGION)

def translate_text(text: str, target_lang: str, source_lang: str="auto") -> str:
    if not ENABLE_TRANSLATE or not text:
        return text
    try:
        res = _client().translate_text(Text=text, SourceLanguageCode=source_lang, TargetLanguageCode=target_lang)
        return res.get("TranslatedText", text)
    except Exception:
        return text  # graceful fallback
