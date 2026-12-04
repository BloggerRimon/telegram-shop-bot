# Personal Binance Pay rollout

The existing Railway production service uses `BINANCE_PAY_RECEIVER_UID` and
`BINANCE_PAY_RECEIVER_NAME` for the verified recipient. Manual purchase
instructions read the same UID. The Binance Pay screen starts a private,
15-minute amount-bound intent and asks the payer to put its random eight-character uppercase alphanumeric Note in the
Binance payment note. Verify Payment looks up the exact note in signed
Pay history. The customer can also reply with the 18-digit receipt Order ID.
The database reserves each note permanently, including after expiry, cancellation
or credit. Existing longer notes still work for their original intents.
Expiry or cancellation does not discard the intent or its evidence. Payments
sent after the deadline stay in admin review. No QR is generated because the
personal Pay API documents no programmatic QR creation endpoint.

## Production configuration

- Store a fresh Binance HMAC API key with Enable Reading only as sealed
  `BINANCE_PAY_API_KEY` and `BINANCE_PAY_API_SECRET` variables. Use a trusted
  egress IP if available and never grant trading, transfers or withdrawals.
- `BINANCE_PAY_ACCEPT_DEPOSITS=1` enables customer intake. If credentials are
  missing, the screen accepts previously paid Order IDs while pausing payment
  instructions. `BINANCE_PAY_PILOT_TELEGRAM_ID` can restrict a pilot when
  public intake is off.
- Keep `BINANCE_PAY_NEW_PAYMENTS=0` and `BINANCE_PAY_AUTO_CREDIT=0` until Binance
  authorizes the account use case and production region and the signed API works.
  Keep `BINANCE_PAY_NOTE_VERIFIED` and `BINANCE_PAY_COMPLETION_VERIFIED` unset until
  a controlled pilot proves exact sender note and reliable completion evidence.
  All four gates must be enabled explicitly for unattended credit.

## Admin review

Open Deposits → Binance Pay Reviews. Recheck the submitted Order ID if the API
lookup is missing, stale or temporarily unavailable. Compare the fresh API
match against the completed incoming record in the receiving Binance account.
Confirm the same Order ID, receiver, amount, currency, timestamp and payer. On
Approve, enter the exact Note observed on the official completed
receipt. That entry attests to completion and confirms the reference belongs
to the bot's original deposit intent. Customer-supplied evidence is
insufficient. The admin cannot approve their own claim. An API record with
a conflicting note, wrong receiver, wrong asset or an explicit nonfinal
status cannot be credited through this flow.

Both identifiers, the wallet change, the deposit ledger and the success
notification records commit together. An interrupted or ambiguous Telegram send
is retained for review without automatic replay because Telegram supplies no
idempotency key. Eight-decimal provider amounts are stored exactly. Payments
requiring more precision than the existing two-decimal wallet stay in review.
