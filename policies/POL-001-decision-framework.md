# POL-001: Fraud decision framework

## 1. Verdicts
Every investigated alert receives exactly one verdict. BLOCK declines the payment, freezes the card and notifies the customer through a trusted channel. REVIEW holds the case for a fraud analyst, who verifies it with the customer (for example by phone or in-app confirmation) within one hour. ALLOW approves the activity with no further action.

## 2. Risk bands
The investigator's risk score sets which verdicts are permitted. A risk score of 0.7 or higher permits BLOCK; BLOCK is appropriate when two or more independent fraud signals agree. A risk score from 0.4 up to 0.7 requires REVIEW. A risk score below 0.4 permits ALLOW. A single unusual signal, with everything else familiar, is never enough on its own to BLOCK.

## 3. When in doubt
If the evidence is incomplete or contradictory, or no policy clearly covers the situation, the verdict is REVIEW. Never ALLOW activity that cannot be justified from the evidence, and never BLOCK on a single unverified signal. A human analyst is the safe default for uncertainty.

## 4. Justification and citations
Every decision states, in plain language, how the cited policy applies to the specific evidence, and cites the policy sections it relies on. Decisions without a valid policy citation are sent to REVIEW.
