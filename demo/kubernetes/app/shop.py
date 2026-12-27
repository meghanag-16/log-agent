"""The services of the demo shop: `python shop.py orders | payments | traffic`.

A customer's order goes nginx -> orders -> payments, and both services write to PostgreSQL.
Two settings of the deployments make a release faulty, see src/emberwatch/demo.py:

RELEASE        payments 2.1.0 reads a field that orders does not send
CACHE_ORDERS   orders keeps every order in memory until it is killed
DELAY_SECONDS  payments waits this long before it answers
"""

import contextlib
import json
import logging
import os
import random
import sys
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pg8000.native

SERVICE = sys.argv[1] if len(sys.argv) > 1 else "orders"
RELEASE = os.getenv("RELEASE", "2.0.0")
CACHE_ORDERS = os.getenv("CACHE_ORDERS", "") == "on"
DELAY_SECONDS = float(os.getenv("DELAY_SECONDS", "0"))
log = logging.getLogger(SERVICE)
cache = []


class JsonLines(logging.Formatter):
    def format(self, record):
        out = {
            "time": datetime.fromtimestamp(record.created, UTC).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if record.exc_info:
            out["exception"] = self.formatException(record.exc_info)
        return json.dumps(out)


def store(table, order, amount):
    """One connection per write: the shop has little traffic, and a database that comes back
    is used again without a restart."""
    db = pg8000.native.Connection(
        "shop", host="postgres", password=os.environ["DB_PASSWORD"], database="shop", timeout=3
    )
    try:
        db.run(f"INSERT INTO {table} (order_id, amount) VALUES (:o, :a)", o=order, a=amount)
    finally:
        db.close()


def call(url, body, timeout):
    data = json.dumps(body).encode()
    request = urllib.request.Request(url, data, {"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=timeout) as r:
        return json.loads(r.read())


def place_order(body):
    order, amount = random.randrange(10**6), body["amount"]
    if CACHE_ORDERS:
        cache.append(bytearray(4_000_000))
        log.info("order %s cached, %s orders in memory", order, len(cache))
    log.info("order %s received, amount %s", order, amount)
    call("http://payments:8000/pay", {"order": order, "amount": amount}, timeout=3)
    store("orders", order, amount)
    log.info("order %s confirmed", order)
    return {"order": order}


def pay(body):
    time.sleep(DELAY_SECONDS)
    amount = body["amount"]
    if RELEASE == "2.1.0":
        amount = f"{amount} {body['currency']}"
    store("payments", body["order"], amount)
    log.info("payment for order %s accepted", body["order"])
    return {"paid": True}


class Handler(BaseHTTPRequestHandler):
    routes = {"/orders": place_order} if SERVICE == "orders" else {"/pay": pay}

    def do_GET(self):  # the health check of Kubernetes
        self.answer(200, {"service": SERVICE, "release": RELEASE})

    def do_POST(self):
        action = self.routes.get(self.path)
        if action is None:
            return self.answer(404, {"error": "no such address"})
        try:
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            self.answer(200, action(body))
        except urllib.error.HTTPError as exc:
            log.error("payments service answered with status %s", exc.code)
            self.answer(502, {"error": "payment failed"})
        except (TimeoutError, urllib.error.URLError) as exc:
            log.error("payments service did not answer: %s", exc)
            self.answer(504, {"error": "payment service unavailable"})
        except pg8000.exceptions.InterfaceError as exc:
            log.error("database not reachable: %s", exc)
            self.answer(503, {"error": "database unavailable"})
        except Exception:
            log.exception("request %s failed", self.path)
            self.answer(500, {"error": "internal error"})

    def answer(self, status, body):
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(body).encode())
        except BrokenPipeError:
            log.warning("the caller hung up before the answer was sent")

    def log_message(self, *args):  # nginx already writes the access log
        pass


def traffic():
    """About two orders a second, for ever."""
    while True:
        with contextlib.suppress(OSError):  # the gateway and the services log what went wrong
            call("http://gateway/orders", {"amount": random.randrange(5, 200)}, timeout=10)
        time.sleep(random.uniform(0.2, 0.8))


if __name__ == "__main__":
    out = logging.StreamHandler(sys.stdout)
    out.setFormatter(JsonLines())
    logging.basicConfig(level=logging.INFO, handlers=[out])
    log.info("%s release %s started", SERVICE, RELEASE)
    if SERVICE == "traffic":
        traffic()
    ThreadingHTTPServer(("", 8000), Handler).serve_forever()
