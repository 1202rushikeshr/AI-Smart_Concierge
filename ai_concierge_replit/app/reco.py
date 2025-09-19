# app/reco.py
import os, json, math, hashlib
from datetime import datetime

# ---------- Config / Flags ----------
ENABLE_PINECONE = os.getenv("ENABLE_PINECONE", "false").lower() == "true"
ENABLE_BEDROCK  = os.getenv("ENABLE_BEDROCK",  "false").lower() == "true"
BEDROCK_REGION  = os.getenv("AWS_REGION", "us-east-1")
LLM_MODEL_ID    = os.getenv("BEDROCK_NLU_MODEL", "amazon.nova-micro-v1:0")
EMBED_MODEL_ID  = os.getenv("BEDROCK_EMBED_MODEL", "amazon.titan-embed-text-v2:0")
PINECONE_INDEX  = os.getenv("PINECONE_INDEX", "hotel-offers")
PINECONE_REGION = os.getenv("PINECONE_REGION", "us-east-1")
EMBED_DIM       = int(os.getenv("EMBED_DIM", "1024"))  # Titan v2 default is 1024

# ---------- Sample offers (tiny catalog) ----------
OFFERS = [
  {"id":"spa20",    "title":"Spa discount",         "subtitle":"20% off massage today",
   "cta":"Book spa",        "code":"SPA20",    "tags":["couple","evening","relax"]},
  {"id":"kidsclub", "title":"Kids Club Pass",       "subtitle":"Free 2-hour session for families",
   "cta":"Add pass",        "code":"KIDS2H",   "tags":["family","afternoon","kids"]},
  {"id":"breakfast","title":"Breakfast Buffet",     "subtitle":"Half-price breakfast before 10am",
   "cta":"Add breakfast",   "code":"BREAK10",  "tags":["morning","all"]},
  {"id":"lateco",   "title":"Late Checkout",        "subtitle":"Stay until 2pm for $20",
   "cta":"Add late checkout","code":"LATE2",   "tags":["all","morning","afternoon"]},
  {"id":"turndown", "title":"Turndown Service",     "subtitle":"Evening turndown with chocolates",
   "cta":"Add turndown",    "code":"TURN",     "tags":["evening","couple"]},
  {"id":"localtour","title":"Old Town Walking Tour","subtitle":"Daily 4pm, family-friendly",
   "cta":"Book tour",       "code":"TOUR4",    "tags":["family","afternoon","outdoor"]},
  {"id":"biryani",  "title":"Midnight Biryani",     "subtitle":"Chef’s special biryani delivered",
   "cta":"Order now",       "code":"BIRYANI",  "tags":["evening","room_service","food"]}
]

# ---------- Optional clients ----------
_bedrock = None
if ENABLE_BEDROCK:
    try:
        import boto3
        _bedrock = boto3.client("bedrock-runtime", region_name=BEDROCK_REGION)
    except Exception as e:
        print("Bedrock unavailable:", e)
        _bedrock = None

_pc = None
_idx = None
def _get_pinecone_index():
    """Return a Pinecone index (creating it if missing), or None."""
    global _pc, _idx
    if not ENABLE_PINECONE:
        return None
    try:
        from pinecone import Pinecone, ServerlessSpec
        api_key = os.environ["PINECONE_API_KEY"]
        _pc = _pc or Pinecone(api_key=api_key)
        names = [i.name for i in _pc.list_indexes()]
        if PINECONE_INDEX not in names:
            _pc.create_index(
                name=PINECONE_INDEX,
                dimension=EMBED_DIM,
                metric="cosine",
                spec=ServerlessSpec(cloud="aws", region=PINECONE_REGION),
            )
        _idx = _pc.Index(PINECONE_INDEX)
        return _idx
    except Exception as e:
        print("Pinecone unavailable:", e)
        return None

# ---------- Embeddings ----------
def _embed(text: str):
    """Get an embedding (Titan if Bedrock is configured, else tiny hash embedding)."""
    if _bedrock:
        try:
            body = json.dumps({"inputText": text})
            res = _bedrock.invoke_model(modelId=EMBED_MODEL_ID, body=body)
            payload = res["body"].read().decode("utf-8")
            data = json.loads(payload)
            vec = data.get("embedding") or data.get("vector") or data.get("embeddings")
            if isinstance(vec, dict):
                vec = vec.get("embedding")
            if isinstance(vec, list):
                return vec
        except Exception as e:
            print("Embed via Bedrock failed, falling back:", e)
    # 64-d hash embedding (fallback so the app keeps running)
    vec = [0.0] * 64
    for w in (text or "").lower().split():
        h = int(hashlib.md5(w.encode()).hexdigest(), 16)
        vec[h % 64] += 1.0
    norm = math.sqrt(sum(v*v for v in vec)) or 1.0
    return [v / norm for v in vec]

# ---------- Seeding ----------
def ensure_offers_seed():
    """One-time upsert of all OFFERS into Pinecone; safe to call at startup."""
    idx = _get_pinecone_index()
    if not idx:
        return
    try:
        stats = idx.describe_index_stats()
        if (stats or {}).get("total_vector_count", 0) > 0:
            return  # already seeded
    except Exception:
        pass

    vectors = []
    for o in OFFERS:
        text = f"{o['title']} {o.get('subtitle','')} tags: {' '.join(o.get('tags',[]))}"
        emb = _embed(text)
        # If Titan not available, EMBED_DIM might differ; Pinecone will still accept upserts that match the index dimension.
        vectors.append({"id": o["id"], "values": emb, "metadata": o})
    idx.upsert(vectors=vectors)
    print(f"Seeded {len(vectors)} offers into Pinecone index '{PINECONE_INDEX}'")

# ---------- Query helpers ----------
def _ctx_to_query(ctx: dict) -> str:
    persona = ctx.get("persona", "")
    lang    = ctx.get("language", "")
    now_h   = ctx.get("hour")
    if now_h is None:
        now_h = datetime.utcnow().hour
    tod = "morning" if now_h < 12 else ("afternoon" if now_h < 17 else "evening")
    want   = ctx.get("text", "")
    return f"{persona} guest; time: {tod}; language: {lang}; need: {want}"

def _choose_from_pinecone(ctx: dict):
    idx = _get_pinecone_index()
    if not idx:
        return None
    qvec = _embed(_ctx_to_query(ctx))
    try:
        res = idx.query(vector=qvec, top_k=1, include_metadata=True)
        matches = res.get("matches") or []
        if matches:
            meta = matches[0].get("metadata") or {}
            # return minimal fields UI expects
            return {k: meta.get(k) for k in ["id","title","subtitle","cta","code"] if meta.get(k)}
    except Exception as e:
        print("Pinecone query failed:", e)
    return None

def _choose_with_llm(ctx: dict):
    if not _bedrock:
        return None

    # keep only what the model needs
    short = [{k: o[k] for k in ["id","title","subtitle","tags"]} for o in OFFERS]
    offer_ids = [o["id"] for o in OFFERS]

    system = (
        "You are a hotel concierge recommender. "
        "Choose ONE offer id from the provided list that best fits the guest context. "
        "Return ONLY a JSON object with key 'id'."
    )

    user = {
        "role":"user",
        "content":[{"text":f"Context: {json.dumps(ctx, ensure_ascii=False)}\n"
                            f"Offers: {json.dumps(short, ensure_ascii=False)}\nJSON:"}]
    }

    # Response schema forces: {"id": "<one of offer_ids>"}
    schema = {
        "type":"object",
        "properties":{"id":{"type":"string","enum":offer_ids}},
        "required":["id"],
        "additionalProperties": False
    }

    try:
        if LLM_MODEL_ID.startswith("amazon.nova"):
            res = _bedrock.converse(
                modelId=LLM_MODEL_ID,
                messages=[{"role":"system","content":[{"text":system}]}, user],
                inferenceConfig={"temperature":0},
                responseSchema={"json": schema},
            )
            content = res["output"]["message"]["content"]
            txt = next((c.get("text") for c in content if "text" in c), "{}")
        else:
            # Fallback for non-Converse providers
            prompt = f"""{system}
Context: {json.dumps(ctx, ensure_ascii=False)}
Offers: {json.dumps(short, ensure_ascii=False)}
Return ONLY JSON like: {{"id":"{offer_ids[0]}"}}.
JSON:"""
            body = json.dumps({"prompt": prompt, "max_tokens": 64, "temperature": 0})
            res = _bedrock.invoke_model(modelId=LLM_MODEL_ID, body=body)
            txt = res["body"].read().decode("utf-8")

        # Parse and map to full offer
        chosen = None
        try:
            chosen = json.loads(txt).get("id")
        except Exception:
            # last-ditch: scan for any known id in the output
            for _id in offer_ids:
                if _id in txt:
                    chosen = _id
                    break

        if chosen in offer_ids:
            for o in OFFERS:
                if o["id"] == chosen:
                    return {k: o[k] for k in ["id","title","subtitle","cta","code"] if k in o}
    except Exception as e:
        print("LLM choose failed:", e)

    return None


# ---------- Public API ----------
def reco_recommend(ctx: dict):
    """
    ctx: {"persona": "...", "language": "...", "text": "...", "hour": int, ...}
    Returns a dict like {"title","subtitle","cta","code"} or None.
    """
    # 1) Pinecone retrieval (if enabled)
    offer = _choose_from_pinecone(ctx)
    if offer:
        return offer

    # 2) Bedrock choose-from-list (works great even without Pinecone)
    offer = _choose_with_llm(ctx)
    if offer:
        return offer

    # 3) Heuristic fallback (time-of-day + persona)
    hour = ctx.get("hour")
    if hour is None:
        hour = datetime.utcnow().hour
    if hour >= 18:
        pool = [o for o in OFFERS if "evening" in o.get("tags",[])] or OFFERS
    elif hour < 12:
        pool = [o for o in OFFERS if "morning" in o.get("tags",[])] or OFFERS
    else:
        pool = [o for o in OFFERS if "afternoon" in o.get("tags",[])] or OFFERS
    # bias by persona when possible
    persona = (ctx.get("persona") or "").lower()
    pool2 = [o for o in pool if persona in " ".join(o.get("tags",[]))]
    pick = (pool2 or pool)[0]
    return {k: pick[k] for k in ["id","title","subtitle","cta","code"] if k in pick}
