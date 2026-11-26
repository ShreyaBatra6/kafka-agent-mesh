# POL-005: Account takeover and new devices

## 1. New device on its own
Customers regularly replace or add phones, laptops and browsers. A device never seen before, with normal amounts, merchants and country, is not evidence of fraud by itself. The verdict is ALLOW, or REVIEW if the risk score is in the review band.

## 2. New device with other anomalies
A new device combined with any other anomaly (a burst of payments, a new or distant country, or an amount far above the customer's history) is the typical pattern of account takeover. Treat the account as compromised: the verdict is BLOCK when the risk score permits it, otherwise REVIEW.
