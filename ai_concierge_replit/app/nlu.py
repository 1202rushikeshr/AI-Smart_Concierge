# app/nlu.py
import os, re, json

USING_BEDROCK = os.getenv("ENABLE_BEDROCK", "false").lower() == "true"
MODEL_ID      = os.getenv("BEDROCK_NLU_MODEL", "anthropic.claude-3-haiku-20240307-v1:0")
REGION        = os.getenv("AWS_REGION", "us-east-1")

_bedrock = None
_is_nova = MODEL_ID.startswith("amazon.nova")
if USING_BEDROCK:
    try:
        import boto3
        _bedrock = boto3.client("bedrock-runtime", region_name=REGION)
    except Exception:
        USING_BEDROCK = False

# --- simple fallback rules ---
_qty = re.compile(r"\b(\d+)\b")
_hk  = re.compile(r"\b(pillow|pillows|towel|towels|blanket|water|almohada|almohadas|toalla|toallas|manta|agua|takiya|tauliya|paani)\b", re.I)
_rs  = re.compile(r"\b(room service|burger|sandwich|order food|servicio a la habitación|hamburguesa|sándwich)\b", re.I)

def _fallback_parse(text: str, language: str):
    t = (text or "").lower()
    if _hk.search(t):
        ents = {}
        m = _qty.search(t)
        if m: ents["quantity"] = int(m.group(1))
        if any(x in t for x in ["pillow","almohada","takiya"]): ents["item"] = "pillow"
        elif any(x in t for x in ["towel","toalla","tauliya"]): ents["item"] = "towel"
        elif any(x in t for x in ["water","agua","paani"]):     ents["item"] = "water"
        return ("housekeeping_request", ents, 0.85)
    if _rs.search(t):
        return ("room_service", {}, 0.8)
    return ("general_help", {}, 0.5)

def parse(text: str, language: str = "en"):
    if USING_BEDROCK and _bedrock:
        try:
            if _is_nova:
                # Use Converse API for Nova
                body = {
                    "messages": [
                        {"role":"user","content":[{"text":
                            f"""Extract intent and entities from the guest request.
Return ONLY JSON like: {{"intent": "...", "entities": {{...}}}}
Intent must be one of: housekeeping_request, room_service, general_help.
Request: {text}
Language: {language}
JSON:"""}]}],
                    "inferenceConfig": {"temperature": 0}
                }
                res = _bedrock.converse(
                    modelId=MODEL_ID,
                    messages=body["messages"],
                    inferenceConfig=body["inferenceConfig"]
                )
                # Nova returns structured message content
                msg = res["output"]["message"]["content"]
                txt = next((c.get("text") for c in msg if "text" in c), None)
                extracted = json.loads(txt) if txt else None
            else:
                # Invoke for non-Nova models
                prompt = f"""Extract intent and entities.
Return ONLY JSON: {{"intent":"...","entities":{{}}}}
Intent in ["housekeeping_request","room_service","general_help"].
Request: {text}
Language: {language}
JSON:"""
                body = json.dumps({"prompt": prompt, "max_tokens": 200, "temperature": 0})
                res = _bedrock.invoke_model(modelId=MODEL_ID, body=body)
                payload = res["body"].read().decode("utf-8")
                # Many providers return JSON within 'output_text' or similar
                try:
                    j = json.loads(payload)
                    output = j.get("output_text") or j.get("generation") or j.get("completions",[{}])[0].get("data",{}).get("text")
                    extracted = json.loads(output) if output else j
                except Exception:
                    extracted = json.loads(payload)

            if isinstance(extracted, dict):
                intent = extracted.get("intent") or "general_help"
                entities = extracted.get("entities") or {}
                return (intent, entities, 0.9)

        except Exception:
            # fall through to rules
            pass

    return _fallback_parse(text, language)
