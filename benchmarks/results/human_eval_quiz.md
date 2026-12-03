# Blind Developer Comprehension Study (10-Minute Quiz)

## Protocol
- Split Python developers randomly into Group A (**Nemus** + `/_nemus/forest/mermaid`) and Group B (**Pure FastAPI** or **Django Ninja**).
- Start timer when participant opens the repository; stop when all 10 answers are written.
- Record **Time-to-Answer (seconds)**, **Correctness (%)**, and **Confidence (1–5)**.

## Questions

- **Q01** (topology): List all business process flow names defined in the system.
- **Q02** (topology): Which waypoints execute concurrently in parallel during order_checkout?
- **Q03** (topology): What is the very first waypoint executed when order_checkout starts?
- **Q04** (topology): List all possible fulfillment/routing decision waypoints inside order_checkout.
- **Q05** (topology): How many total business flows exist in the Process Forest?
- **Q06** (reliability): Which waypoint in order_checkout declares a RetryPolicy?
- **Q07** (reliability): What is the max_attempts value configured on assess_fraud_risk?
- **Q08** (reliability): Which waypoint in order_checkout has a Saga compensation rollback handler?
- **Q09** (reliability): Which waypoint declares a per-node wall-clock timeout badge?
- **Q10** (reliability): Does order_refund declare any Saga compensation handler?
