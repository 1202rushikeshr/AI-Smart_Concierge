import os, json
from typing import Dict, Any, Tuple
import boto3

AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
BEDROCK_MODEL_ID = os.getenv("BEDROCK_NLU_MODEL", "amazon.nova-micro-v1:0")
EMBED_MODEL_ID = os.getenv("BEDROCK_EMBED_MODEL", "amazon.titan-embed-text-v2:0")

def _bedrock_client():
    return boto3.client("bedrock-runtime", region_name=AWS_REGION)

def nlu_intent_entities(text: str) -> Tuple[str, Dict[str, Any], float]:
    prompt = {
        "inputText": (
            "You are an NLU for a hotel concierge. "
            "Extract intent (one of: housekeeping_request, room_service, general_help) "
            "and entities (item, quantity if any). "
            "Respond ONLY as compact JSON: {\"intent\":\"...\",\"entities\":{...},\"confidence\":0..1}. "
            f"Text: {text}"
        ),
        "textGenerationConfig": {"maxTokenCount": 300, "temperature": 0}
    }
    br = _bedrock_client()
    res = br.invoke_model(modelId=BEDROCK_MODEL_ID, body=json.dumps(prompt))
    body = json.loads(res["body"].read())
    if "outputText" in body:
        parsed = json.loads(body["outputText"])
    elif "results" in body and body["results"]:
        parsed = json.loads(body["results"][0]["outputText"])
    else:
        parsed = {"intent":"general_help","entities":{},"confidence":0.5}
    intent = parsed.get("intent","general_help")
    entities = parsed.get("entities",{})
    conf = float(parsed.get("confidence", 0.8))
    return intent, entities, conf

def embed_text(text: str):
    br = _bedrock_client()
    payload = {"inputText": text}
    res = br.invoke_model(modelId=EMBED_MODEL_ID, body=json.dumps(payload))
    body = json.loads(res["body"].read())
    if "embedding" in body and "values" in body["embedding"]:
        return body["embedding"]["values"]
    if "embeddings" in body and body["embeddings"]:
        emb = body["embeddings"][0]
        return emb.get("embedding") or emb.get("values")
    return None
