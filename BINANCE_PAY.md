# Personal Binance Pay rollout

The existing Railway production service uses `BINANCE_PAY_RECEIVER_UID` and
`BINANCE_PAY_RECEIVER_NAME` for the verified recipient. Manual purchase
instructions read the same UID. The Binance Pay screen starts a private,
one-hour intent and asks the payer to put its random SL- reference in the
Binance payment note. The customer can reply with the 18-digit receipt Order ID.

## Production configuration

- Store a fresh Binance HMAC API key with Enable Reading only as sealed
  `BINANCE_PAY_API_KEY` and `BINANCE_PAY_API_SECRET` variables. Use a trusted
  egress IP if available and never grant trading, transfers or withdrawals.
- `BINANCE_PAY_ACCEPT_DEPOSITS=1` enables customer intake. If credentials are
  missing, the screen accepts previously paid Order IDs while pausing payment
  instructions. `BINANCE_PAY_PILOT_TELEGRAM_ID` can restrict a pilot when
  public intake is off.
- Keep `BINANCE_PAY_AUTO_CREDIT=0` until live testing establishes that the note
  survives in authenticated API results, the provider confirms completion, and
  activation is explicitly approved.

## Admin review

Open Deposits → Binance Pay Reviews. Recheck the submitted Order ID if the API
lookup is missing, stale or temporarily unavailable. Compare the fresh API
match against the completed incoming record in the receiving Binance account.
Confirm the same Order ID, receiver, amount, currency, timestamp and payer. On
Approve, enter the full SL- reference observed on the official completed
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
