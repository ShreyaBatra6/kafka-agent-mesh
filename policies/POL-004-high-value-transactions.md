# POL-004: High-value and unusual-amount transactions

## 1. Amount as a single signal
A payment far above the customer's usual spending, made from their usual device in their usual country, is a single unusual signal. Genuine customers occasionally make large purchases such as flights, holidays or electronics. The verdict is REVIEW: an analyst confirms the purchase with the customer before it is treated as fraud. Do not BLOCK on amount alone.

## 2. Amount combined with other signals
A large unusual amount together with a device never seen before, a new country, or a preceding burst of small payments indicates account takeover or a cash-out after card testing. The verdict is BLOCK.

## 3. Amounts within history
A payment that is large in absolute terms but within the range of the customer's own past payments is not an anomaly. Unless other signals are present, the verdict is ALLOW.
