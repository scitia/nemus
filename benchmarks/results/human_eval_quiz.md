# Blind Developer Comprehension Study (10-Minute Quiz)

## Protocol
- Split Python developers randomly into Group A (**Nemus** + `/_nemus/forest/mermaid`) and Group B (**Pure FastAPI** or **Django Ninja**).
- Start timer when participant opens the repository; stop when all 10 answers are written.
- Record **Time-to-Answer (seconds)**, **Correctness (%)**, and **Confidence (1–5)**.

## Questions

- **Q01** (topology): List all business process / workflow names implemented in this service (e.g. order_checkout, order_refund, order_status).
- **Q02** (topology): Which two operations execute concurrently in parallel during checkout?
- **Q03** (topology): What is the very first domain step executed when checkout starts?
- **Q04** (topology): List the 3 possible fulfillment/routing outcome steps inside checkout (manual review, express dispatch, standard dispatch).
- **Q05** (topology): How many distinct business processes / endpoints exist in total?
- **Q06** (reliability): Which operation in checkout is wrapped with automatic retry logic?
- **Q07** (reliability): What is the maximum number of retry attempts configured for fraud scoring?
- **Q08** (reliability): Which operation in checkout has a rollback / compensation handler if a later step fails?
- **Q09** (reliability): Which operation enforces a dedicated per-step timeout?
- **Q10** (reliability): Does the refund process declare any Saga rollback / compensation handler?
