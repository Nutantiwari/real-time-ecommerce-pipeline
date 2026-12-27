import json
import os
import urllib.request
import uuid
from datetime import datetime, timezone
from typing import Any, Optional

from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse
from kafka import KafkaProducer
from pydantic import BaseModel

app = FastAPI(title="VERVEMART — Marketplace")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "ecommerce-events")
KAFKA_ENABLED = os.getenv("KAFKA_ENABLED", "false").lower() in {"1", "true", "yes"}

_producer: Optional[KafkaProducer] = None
LAST_EVENT: Optional[dict[str, Any]] = None

FALLBACK_PRODUCTS = [
    {
        "id": 1,
        "title": "Studio ANC Wireless Headphones",
        "category": "Electronics",
        "brand": "SoundPulse",
        "price": 2499,
        "discountPercentage": 37,
        "rating": 4.8,
        "thumbnail": "https://cdn.dummyjson.com/product-images/mobile-accessories/apple-airpods-max-silver/thumbnail.webp",
    },
    {
        "id": 2,
        "title": "Embroidered Cotton Kurti Set",
        "category": "Girls Apparel",
        "brand": "Aaravya Looms",
        "price": 1199,
        "discountPercentage": 48,
        "rating": 4.8,
        "thumbnail": "https://cdn.dummyjson.com/product-images/womens-dresses/dress-pea-green/thumbnail.webp",
    },
    {
        "id": 3,
        "title": "Heavyweight Zip Fleece Hoodie",
        "category": "Boys Apparel",
        "brand": "Rift Street",
        "price": 1599,
        "discountPercentage": 36,
        "rating": 4.8,
        "thumbnail": "https://cdn.dummyjson.com/product-images/mens-shirts/blue-&-black-check-shirt/thumbnail.webp",
    },
    {
        "id": 4,
        "title": "Aged Basmati Rice & Pantry Pack",
        "category": "Grocery",
        "brand": "FarmHarvest",
        "price": 649,
        "discountPercentage": 28,
        "rating": 4.9,
        "thumbnail": "https://cdn.dummyjson.com/product-images/groceries/rice/thumbnail.webp",
    },
]


def get_producer() -> Optional[KafkaProducer]:
    global _producer
    if not KAFKA_ENABLED:
        return None
    if _producer is None:
        _producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            acks="all",
            retries=2,
            request_timeout_ms=3000,
        )
    return _producer


def publish_to_kafka(payload: dict[str, Any]) -> bool:
    producer = get_producer()
    if producer is None:
        return False
    future = producer.send(TOPIC, payload)
    future.get(timeout=4)
    producer.flush()
    return True


class OrderRequest(BaseModel):
    product_name: str
    amount: float
    payment_status: str = "SUCCESS"
    user_id: Optional[str] = None


@app.get("/api/catalog")
def catalog() -> JSONResponse:
    try:
        req = urllib.request.Request(
            "https://dummyjson.com/products?limit=48",
            headers={"User-Agent": "VERVEMART/1.0"},
        )
        with urllib.request.urlopen(req, timeout=4) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        items = []
        for p in data.get("products", []):
            cat = p.get("category", "General")
            if cat in {"smartphones", "laptops", "tablets", "mobile-accessories"}:
                dept = "Electronics"
            elif cat in {"womens-dresses", "tops", "womens-shoes", "womens-bags", "womens-jewellery"}:
                dept = "Girls Apparel"
            elif cat in {"mens-shirts", "mens-shoes", "mens-watches"}:
                dept = "Boys Apparel"
            elif cat == "groceries":
                dept = "Grocery"
            elif cat in {"home-decoration", "kitchen-accessories", "furniture"}:
                dept = "Home & Kitchen"
            else:
                dept = "Beauty & Care"

            items.append(
                {
                    "id": p["id"],
                    "name": p["title"],
                    "dept": dept,
                    "brand": p.get("brand") or "VERVEMART",
                    "price": round(float(p["price"]) * 84),
                    "discount": round(float(p.get("discountPercentage", 15))),
                    "rating": p.get("rating", 4.6),
                    "thumb": p.get("thumbnail", ""),
                }
            )
        if items:
            return JSONResponse({"source": "dummyjson", "items": items})
    except Exception:
        pass

    items = [
        {
            "id": p["id"],
            "name": p["title"],
            "dept": p["category"],
            "brand": p["brand"],
            "price": p["price"],
            "discount": p["discountPercentage"],
            "rating": p["rating"],
            "thumb": p["thumbnail"],
        }
        for p in FALLBACK_PRODUCTS
    ]
    return JSONResponse({"source": "fallback", "items": items})


STOREFRONT_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>VERVEMART — Live Marketplace</title>
  <style>
    :root {
      --bg: #eaeded; --paper: #fff; --ink: #0f1111; --muted: #565959;
      --line: #d5d9d9; --nav: #131921; --subnav: #232f3e; --gold: #febd69;
      --cta: #ffd814; --buy: #ffa41c; --link: #007185; --ok: #067d62; --bad: #b12704;
    }
    * { box-sizing: border-box; font-family: Arial, sans-serif; }
    body { margin: 0; background: var(--bg); color: var(--ink); }
    header {
      position: sticky; top: 0; z-index: 20; background: var(--nav); color: #fff;
      padding: 10px 14px; display: flex; gap: 10px; align-items: center; flex-wrap: wrap;
    }
    .logo { color: #fff; text-decoration: none; font-weight: 800; font-size: 1.25rem; }
    .logo span { color: var(--gold); }
    .search { flex: 1; min-width: 220px; display: flex; height: 38px; border-radius: 4px; overflow: hidden; }
    .search input { flex: 1; border: 0; padding: 0 12px; outline: none; }
    .search button { border: 0; background: var(--gold); color: var(--ink); font-weight: 700; padding: 0 14px; cursor: pointer; }
    .hdr-actions { display: flex; gap: 8px; flex-wrap: wrap; }
    .hdr-btn { border: 0; border-radius: 4px; padding: 8px 11px; font-weight: 700; cursor: pointer; }
    .dup-btn { background: #e2e8f0; color: var(--ink); }
    .fail-btn { background: var(--bad); color: #fff; }
    .cart-top-btn { background: var(--gold); color: var(--ink); }
    .subnav {
      background: var(--subnav); padding: 6px 14px; display: flex; gap: 6px; overflow-x: auto;
    }
    .subnav button {
      background: transparent; color: #fff; border: 0; border-radius: 3px;
      padding: 5px 10px; font-weight: 700; white-space: nowrap; cursor: pointer;
    }
    .subnav button.active { background: var(--gold); color: var(--ink); }
    .wrap { max-width: 1440px; margin: 0 auto; padding: 14px; }
    .banner {
      background: linear-gradient(180deg, #232f3e, #37475a); color: #fff;
      padding: 22px 24px; border-radius: 4px; margin-bottom: 14px;
    }
    .banner h1 { margin: 0 0 6px; font-size: clamp(1.4rem, 3vw, 2.1rem); }
    .banner p { margin: 0; color: #e5e7eb; font-size: 0.94rem; }
    .grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(235px, 1fr)); gap: 12px; }
    .card {
      background: #fff; border: 1px solid var(--line); padding: 12px;
      display: flex; flex-direction: column; justify-content: space-between; gap: 8px;
    }
    .thumb {
      height: 165px; width: 100%; object-fit: cover; background: #f7fafa; border: 1px solid var(--line);
    }
    .dept { font-size: 0.75rem; color: var(--link); font-weight: 700; }
    .title { font-size: 0.95rem; font-weight: 700; line-height: 1.3; }
    .price { font-size: 1.22rem; font-weight: 800; }
    .btns { display: grid; grid-template-columns: 1fr 1fr; gap: 6px; }
    .btns button { border: 0; border-radius: 999px; padding: 8px; font-weight: 700; cursor: pointer; }
    .cart-btn { background: var(--cta); color: var(--ink); }
    .buy-btn { background: var(--buy); color: var(--ink); }
    .modal-bg {
      position: fixed; inset: 0; background: rgba(0,0,0,0.55);
      display: none; align-items: center; justify-content: center; padding: 14px; z-index: 50;
    }
    .modal-bg.open { display: flex; }
    .modal {
      width: min(440px, 100%); background: #fff; border-radius: 8px; padding: 18px; display: grid; gap: 10px;
    }
    .toast {
      position: fixed; left: 50%; bottom: 18px; transform: translateX(-50%);
      background: var(--nav); color: #fff; padding: 10px 18px; border-radius: 4px;
      border-bottom: 3px solid var(--gold); font-weight: 700; display: none; z-index: 80;
    }
    .toast.show { display: block; }
  </style>
</head>
<body>
  <header>
    <a class="logo" href="#">verve<span>mart</span></a>
    <div class="search">
      <input id="q" type="search" placeholder="Search real products from catalog..." oninput="render()" />
      <button type="button" onclick="render()">Search</button>
    </div>
    <div class="hdr-actions">
      <button type="button" class="hdr-btn dup-btn" onclick="triggerEvent('/api/duplicate', 'Duplicate Order')">
        Duplicate Order
      </button>
      <button type="button" class="hdr-btn fail-btn" onclick="triggerEvent('/api/invalid', 'Failed Event')">
        Send Failed Event
      </button>
      <button type="button" class="hdr-btn cart-top-btn" onclick="openCart()">
        Cart (<span id="bagCount">0</span>)
      </button>
    </div>
  </header>

  <nav class="subnav" id="tabs"></nav>

  <main class="wrap">
    <section class="banner">
      <h1>VERVEMART • Live Catalog & Instant Checkout</h1>
      <p>Use <b>SAVE10</b> in your cart • Use header buttons to test <b>Duplicate Order</b> & <b>Send Failed Event</b>.</p>
    </section>
    <section class="grid" id="grid"></section>
  </main>

  <div class="modal-bg" id="cartModal" onclick="closeCart()">
    <div class="modal" onclick="event.stopPropagation()">
      <h3 style="margin:0;">Shopping Cart</h3>
      <div id="bagItems" style="display:grid;gap:6px;max-height:240px;overflow:auto;"></div>
      <div style="display:flex;gap:6px;">
        <input id="code" placeholder="SAVE10" style="flex:1;padding:8px;border:1px solid var(--line);border-radius:4px;" />
        <button type="button" onclick="applyCode()" style="padding:8px 12px;font-weight:700;">Apply</button>
      </div>
      <div id="bagTotal" style="font-weight:800;"></div>
      <button type="button" class="buy-btn" style="border:0;border-radius:999px;padding:10px;font-weight:700;cursor:pointer;" onclick="checkout()">Checkout</button>
    </div>
  </div>

  <div class="modal-bg" id="receiptModal" onclick="document.getElementById('receiptModal').classList.remove('open')">
    <div class="modal" id="receiptBox" onclick="event.stopPropagation()"></div>
  </div>

  <div class="toast" id="toast"></div>

  <script>
    const DEPTS = ["All", "Electronics", "Girls Apparel", "Boys Apparel", "Grocery", "Home & Kitchen", "Beauty & Care"];
    let items = [], activeDept = "All", bag = [], disc = 0;

    function showToast(msg) {
      const t = document.getElementById("toast");
      t.textContent = msg; t.classList.add("show");
      setTimeout(() => t.classList.remove("show"), 2600);
    }

    function renderTabs() {
      document.getElementById("tabs").innerHTML = DEPTS.map(d =>
        `<button class="${d===activeDept?'active':''}" onclick="activeDept='${d}';renderTabs();render();">${d}</button>`
      ).join("");
    }

    function render() {
      const q = document.getElementById("q").value.trim().toLowerCase();
      const list = items.filter(i =>
        (activeDept === "All" || i.dept === activeDept) &&
        (!q || i.name.toLowerCase().includes(q) || i.dept.toLowerCase().includes(q))
      );
      document.getElementById("grid").innerHTML = list.map(i => `
        <article class="card">
          <div>
            <img class="thumb" src="${i.thumb}" alt="${i.name}" loading="lazy" onerror="this.style.display='none'" />
            <div class="dept">${i.brand} • ${i.dept}</div>
            <div class="title">${i.name}</div>
            <div style="font-size:0.82rem;color:#b45309;font-weight:700;">★ ${i.rating} • -${i.discount}%</div>
          </div>
          <div>
            <div class="price" style="margin:6px 0;">₹${Number(i.price).toLocaleString("en-IN")}</div>
            <div class="btns">
              <button class="cart-btn" onclick="addBag(${i.id})">Add to Cart</button>
              <button class="buy-btn" onclick="buyOne(${i.id})">Buy Now</button>
            </div>
          </div>
        </article>
      `).join("");
    }

    function addBag(id) {
      const p = items.find(x => x.id === id);
      const ex = bag.find(x => x.id === id);
      if (ex) ex.qty += 1; else bag.push({ ...p, qty: 1 });
      document.getElementById("bagCount").textContent = bag.reduce((s, x) => s + x.qty, 0);
      showToast("Added to Cart");
    }

    function openCart() {
      document.getElementById("bagItems").innerHTML = bag.length
        ? bag.map(x => `<div style="display:flex;justify-content:space-between;border:1px solid var(--line);padding:8px;"><span>${x.name} × ${x.qty}</span><b>₹${(x.price*x.qty).toLocaleString("en-IN")}</b></div>`).join("")
        : "<p>Cart is empty.</p>";
      const sub = bag.reduce((s, x) => s + x.price * x.qty, 0);
      const total = Math.round(sub * (1 - disc));
      document.getElementById("bagTotal").textContent = `Total: ₹${total.toLocaleString("en-IN")}`;
      document.getElementById("cartModal").classList.add("open");
    }
    function closeCart() { document.getElementById("cartModal").classList.remove("open"); }
    function applyCode() { disc = document.getElementById("code").value.trim().toUpperCase() === "SAVE10" ? 0.1 : 0; openCart(); showToast(disc ? "SAVE10 applied" : "Try SAVE10"); }

    async function triggerEvent(endpoint, label) {
      try {
        const res = await fetch(endpoint, { method: "POST" });
        const data = await res.json();
        showToast(data.ok ? `${label} sent to Kafka` : `${label} failed (check KAFKA_ENABLED=true)`);
      } catch (e) {
        showToast(`${label} error: ${e.message}`);
      }
    }

    async function sendOrder(name, amount) {
      const res = await fetch("/api/order", {
        method: "POST", headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ product_name: name, amount, payment_status: "SUCCESS" })
      });
      const data = await res.json();
      document.getElementById("receiptBox").innerHTML = `
        <h3 style="margin:0;">Order Confirmed</h3>
        <div><b>Order ID:</b> ${data.order_id}</div>
        <div><b>Item:</b> ${name}</div>
        <div><b>Amount:</b> ₹${Number(amount).toLocaleString("en-IN")}</div>
        <div><b>Stream:</b> ${data.kafka_published ? "Kafka Live" : "Cloud Demo Mode"}</div>
        <button onclick="document.getElementById('receiptModal').classList.remove('open')" style="padding:9px;font-weight:700;">Done</button>
      `;
      document.getElementById("receiptModal").classList.add("open");
    }

    async function buyOne(id) {
      const p = items.find(x => x.id === id);
      await sendOrder(p.name, p.price);
    }

    async function checkout() {
      if (!bag.length) return showToast("Cart is empty");
      const sub = bag.reduce((s, x) => s + x.price * x.qty, 0);
      const total = Math.round(sub * (1 - disc));
      const label = bag.length === 1 ? bag[0].name : `${bag.reduce((s, x) => s + x.qty, 0)} items`;
      closeCart();
      await sendOrder(label, total);
      bag = []; disc = 0;
      document.getElementById("bagCount").textContent = "0";
    }

    (async () => {
      renderTabs();
      const res = await fetch("/api/catalog");
      const data = await res.json();
      items = data.items || [];
      render();
    })();
  </script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
def index() -> str:
    return STOREFRONT_HTML


@app.post("/api/order")
def create_order(req: OrderRequest) -> dict[str, Any]:
    global LAST_EVENT
    order_id = f"ORD-{uuid.uuid4().hex[:8].upper()}"
    event = {
        "event_id": str(uuid.uuid4()),
        "order_id": order_id,
        "user_id": req.user_id or f"USR-{uuid.uuid4().hex[:4].upper()}",
        "product_name": req.product_name,
        "amount": req.amount,
        "payment_status": req.payment_status,
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
    }
    LAST_EVENT = event
    published = False
    try:
        published = publish_to_kafka(event)
    except Exception:
        published = False
    return {"ok": True, "order_id": order_id, "kafka_published": published}


@app.post("/api/duplicate")
def duplicate_order() -> dict[str, Any]:
    if LAST_EVENT is None:
        return {"ok": False, "kafka_enabled": KAFKA_ENABLED, "reason": "no_last_event"}
    try:
        ok = publish_to_kafka(LAST_EVENT)
        return {"ok": ok, "kafka_enabled": KAFKA_ENABLED, "order_id": LAST_EVENT["order_id"]}
    except Exception as exc:
        return {"ok": False, "kafka_enabled": KAFKA_ENABLED, "error": str(exc)}


@app.post("/api/invalid")
def invalid_order() -> dict[str, Any]:
    bad_event = {
        "order_id": "BAD-EVENT",
        "user_id": "USR-999",
        "product_name": "Bad",
        "amount": -1,
        "payment_status": "SUCCESS",
    }
    try:
        ok = publish_to_kafka(bad_event)
        return {"ok": ok, "kafka_enabled": KAFKA_ENABLED, "order_id": bad_event["order_id"]}
    except Exception as exc:
        return {"ok": False, "kafka_enabled": KAFKA_ENABLED, "error": str(exc)}
