
# app/i18n.py
STRINGS = {
  "eta_msg": {
    "en": "Your request is on the way (~{eta} minutes).",
    "es": "Su solicitud está en camino (~{eta} minutos).",
    "hi": "आपका अनुरोध रास्ते में है (~{eta} मिनट)."
  },
  "offer_msg": {
    "en": "Would you like {title}?",
    "es": "¿Le gustaría {title}?",
    "hi": "क्या आप {title} चाहेंगे?"
  },
  "feedback_prompt": { "en": "How was the service?", "es": "¿Cómo fue el servicio?", "hi": "सेवा कैसी रही?" }
}

def t(lang, key, **kwargs):
    s = STRINGS.get(key, {}).get(lang, STRINGS.get(key, {}).get("en",""))
    return s.format(**kwargs) if kwargs else s
