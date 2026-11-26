# POL-002: Card testing and velocity abuse

## 1. Definition
Card testing is when a fraudster makes several small payments in quick succession, usually online or for subscriptions, to check that stolen card details work before attempting larger purchases. It typically comes from a device the cardholder has never used. Small amounts are the point of the attack and do not reduce the risk.

## 2. Required action
A burst of payments within a few minutes from a device never seen before on the account is treated as confirmed card testing. The verdict is BLOCK: the card is frozen immediately, because larger fraudulent purchases usually follow within hours.

## 3. Exceptions
A burst of payments from the customer's own, long-used device at merchants they already use (for example buying several event tickets, or splitting a bill) is not card testing. With no other fraud signal, the verdict is REVIEW, so an analyst can confirm with the customer, rather than BLOCK.
