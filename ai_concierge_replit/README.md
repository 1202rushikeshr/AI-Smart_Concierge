# AI Smart Concierge (Replit MVP) — Full Demo (6 Capabilities)

Covers: 1) Request capture, 2) Multilingual support, 3) Real-time routing & assignment, 4) Personalized recommendations, 5) Proactive reminders, 6) Feedback & escalation.

## Run (Replit)
1. Create a Python Repl, upload files, then:
```
pip install -r requirements.txt
python -m uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload
```
2. Open the webview:
   - Guest: `/guest`
   - Staff: `/staff`

## Enable AWS Bedrock + Pinecone (optional)
Set secrets in Replit:
- `ENABLE_BEDROCK` = `true`
- `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`
- (optional) `BEDROCK_NLU_MODEL` = `amazon.nova-micro-v1:0`
- (optional) `BEDROCK_EMBED_MODEL` = `amazon.titan-embed-text-v2:0`

Pinecone:
- `ENABLE_PINECONE` = `true`
- `PINECONE_API_KEY`
- (optional) `PINECONE_INDEX` (default `hotel-offers`)

## Demo script
- Guest asks for “two extra pillows” (or Spanish/Hindi translit).
- Staff sees task pop in, accepts, completes.
- Guest receives ETA + offer; after completion they get feedback prompt.
- Set a reminder from Guest page → reminder event fires (proactive alert).
- Submit low rating (<=3) → escalation event appears on staff dashboard.


---

## New: Amazon Translate & Confluent Cloud Kafka

### Amazon Translate (auto translation)
Add to Replit Secrets:
- `ENABLE_TRANSLATE` = `true`
- `OPERATING_LANG` = `en`  (hotel ops language)
- `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`

What it does:
- Translates guest free text to `OPERATING_LANG` for staff (`opsText` on events)
- Translates offer title/subtitle back to the guest’s language

### Confluent Cloud Kafka (optional event bus)
Add to Replit Secrets:
- `ENABLE_KAFKA` = `true`
- `KAFKA_BOOTSTRAP` = `pkc-xxxxx.region.aws.confluent.cloud:9092`
- `KAFKA_USERNAME` = API Key
- `KAFKA_PASSWORD` = API Secret
- (optional) `KAFKA_TOPIC` = `concierge.events`
- (optional) `KAFKA_GROUP` = `concierge-demo-group`
- (optional) `KAFKA_SECURITY_PROTOCOL` = `SASL_SSL` (default)
- (optional) `KAFKA_MECHANISM` = `PLAIN` (default)

What it does:
- Publishes `request.created`, `request.accepted`, `request.completed`, `feedback.received`
- Background consumer bridges Kafka → live SSE so you can see external events appear on `/staff`
