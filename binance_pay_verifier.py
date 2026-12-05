"""Private, read-only transport for the separate Binance Pay verifier."""
import hashlib
import hmac
import json
import os
import re
import secrets
from dataclasses import asdict
from http.server import BaseHTTPRequestHandler, HTTPServer
from time import time
from urllib.parse import urlsplit

import requests
from urllib3.exceptions import HTTPError

import binance_pay as pay


PATH = "/verify"
FLY_VERIFIER_URL = "https://supremeleader-personal-pay-verifier.fly.dev/verify"
MAX_BODY = 4096
MAX_AGE = 120
NOTE = re.compile(r"(?:[A-Z0-9]{8}|SL-[a-f0-9]{32})")
NONCE = re.compile(r"[0-9a-f]{32}")
STATUSES = {
    "api_unavailable", "history_incomplete", "not_found", "ambiguous",
    "payment_inconclusive", "amount_mismatch", "late_payment",
    "ownership_conflict", "ownership_verified", "ownership_pending",
}


def verifier_key():
    value = os.getenv("BINANCE_PAY_VERIFIER_SECRET", "")
    return bytes.fromhex(value) if re.fullmatch(r"[0-9a-fA-F]{64}", value) else None


def remote_config():
    url = os.getenv("BINANCE_PAY_VERIFIER_URL", "")
    try:
        target = urlsplit(url)
    except ValueError:
        return None
    key = verifier_key()
    allowed = url == FLY_VERIFIER_URL or re.fullmatch(r"[a-z0-9-]+\.onrender\.com", target.netloc)
    if (key and allowed and target.scheme == "https"
            and target.path == PATH and not target.query and not target.fragment):
        return url, key
    return None


def encoded(value):
    return json.dumps(value, separators=(",", ":")).encode("utf-8")


def signature(key, direction, nonce, body):
    prefix = f"binance-pay-v1\n{direction}\n{PATH}\n{nonce}\n".encode("ascii")
    return hmac.new(key, prefix + body, hashlib.sha256).hexdigest()


def unavailable():
    return pay.Verification("api_unavailable")


def remote_lookup(order, receiver, note, created_ms, expires_ms, expected_amount):
    config = remote_config()
    if not config or receiver != pay.receiver_uid():
        return unavailable()
    url, key = config
    nonce = secrets.token_hex(16)
    body = encoded({
        "sent_at": int(time()), "nonce": nonce, "order": order, "receiver": receiver,
        "note": note, "created_ms": created_ms, "expires_ms": expires_ms,
        "amount": str(expected_amount) if expected_amount is not None else None,
    })
    try:
        with requests.post(url, data=body, headers={
            "Content-Type": "application/json",
            "X-Pay-Signature": signature(key, "request", nonce, body),
        }, timeout=(5, 82), allow_redirects=False, stream=True) as response:
            if response.status_code != 200:
                return unavailable()
            # The verifier signs the JSON body before HTTP content encoding.
            raw = response.raw.read(MAX_BODY + 1, decode_content=True)
            supplied = response.headers.get("X-Pay-Signature", "")
            if (len(raw) > MAX_BODY or not re.fullmatch(r"[0-9a-f]{64}", supplied)
                    or not hmac.compare_digest(supplied, signature(key, "response", nonce, raw))):
                return unavailable()
        data = json.loads(raw)
        if (data["status"] not in STATUSES or type(data["payment_final"]) is not bool
                or type(data["ownership_verified"]) is not bool):
            return unavailable()
        if data["amount"] is not None:
            data["amount"] = pay.as_amount(data["amount"])
            if data["amount"] is None:
                return unavailable()
        return pay.Verification(**data)
    except (requests.RequestException, HTTPError, OSError, ValueError, TypeError, KeyError):
        return unavailable()


def verify_request(key, raw, supplied, seen, now):
    if len(raw) > MAX_BODY or not re.fullmatch(r"[0-9a-f]{64}", supplied):
        return None
    try:
        data = json.loads(raw)
        nonce, sent_at = data["nonce"], data["sent_at"]
        if (not NONCE.fullmatch(nonce) or type(sent_at) is not int or abs(now - sent_at) > MAX_AGE
                or not hmac.compare_digest(supplied, signature(key, "request", nonce, raw))):
            return None
        for stored in [stored for stored, until in seen.items() if until < now]:
            del seen[stored]
        if nonce in seen or len(seen) >= 1024:
            return None
        seen[nonce] = sent_at + MAX_AGE
        order, receiver, note = data["order"], data["receiver"], data["note"]
        start, end = data["created_ms"], data["expires_ms"]
        amount = pay.as_amount(data["amount"])
        if (receiver != pay.receiver_uid() or not receiver or not NOTE.fullmatch(note)
                or (order is not None and not pay.ORDER_ID.fullmatch(order))
                or (data["amount"] is not None and (amount is None or amount <= 0))
                or (order is None and amount is None) or type(start) is not int
                or type(end) is not int or not 0 < start <= end):
            return None
        result = asdict(pay.lookup_direct(
            order, receiver, note, start, end, amount, origin="https://api.binance.com",
            allow_pilot_grace=True,
        ))
        if result["amount"] is not None:
            result["amount"] = format(result["amount"], "f")
        reply = encoded(result)
        return reply, signature(key, "response", nonce, reply)
    except (ValueError, TypeError, KeyError):
        return None


def main():
    key = verifier_key()
    if not key or not pay.can_lookup_direct():
        raise SystemExit("The Binance Pay verifier requires its own read-only credentials and signing key.")
    seen = {}

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200 if self.path == "/health" else 404)
            self.end_headers()

        def do_POST(self):
            length = self.headers.get("Content-Length", "")
            if self.path != PATH or not re.fullmatch(r"[0-9]{1,4}", length) or not 0 < int(length) <= MAX_BODY:
                self.send_error(400)
                return
            self.connection.settimeout(5)
            result = verify_request(key, self.rfile.read(int(length)), self.headers.get("X-Pay-Signature", ""), seen, int(time()))
            if result is None:
                self.send_error(403)
                return
            reply, signed = result
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(reply)))
            self.send_header("X-Pay-Signature", signed)
            self.end_headers()
            self.wfile.write(reply)

    HTTPServer(("0.0.0.0", int(os.getenv("PORT", "10000"))), Handler).serve_forever()


if __name__ == "__main__":
    main()
