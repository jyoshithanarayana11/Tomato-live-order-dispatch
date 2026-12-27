import hmac
import hashlib 
import os
import asyncio
import json
from fastapi import Request
from fastapi.responses import StreamingResponse
from fastapi import HTTPException
from fastapi import FastAPI
from pydantic import BaseModel
from uuid import uuid4  

app = FastAPI(
    title="Tomato Live",
    description="Order Dispatch and Live Tracking Backend"
)
class Order(BaseModel):
    customer_name: str
    restaurant_name: str
    food_item: str
    total: float
orders = []    

@app.get("/")
def home():
    return {
        "message": "Tomato Live Backend is running!"
    }

@app.get("/health")
def health():
    return {
        "status": "working"  
    } 
@app.post("/api/orders")
def create_order(order: Order):
    new_order = {
        "id": str(uuid4()),
        "customer_name": order.customer_name,
        "restaurant_name": order.restaurant_name,
        "food_item": order.food_item,
        "total": order.total,
        "status": "PLACED"
    }

    orders.append(new_order)
    return new_order

@app.get("/api/orders/{order_id}")
def get_order(order_id: str):

    for order in orders:
        if order["id"] == order_id:
            return order

    raise HTTPException(
        status_code=404,
        detail="Order not found"
    )
    
@app.post("/api/orders/{order_id}/status")
def update_order_status(order_id: str, status: str):

    allowed_statuses = [
        "ACCEPTED",
        "READY",
        "PICKED_UP",
        "DELIVERED",
        "CANCELLED"
    ]

    if status not in allowed_statuses:
        raise HTTPException(
            status_code=400,
            detail="Invalid order status"
        )

    for order in orders:
        if order["id"] == order_id:

            order["status"] = status

            return {
                "message": "Order status updated",
                "order": order
            }

    raise HTTPException(
        status_code=404,
        detail="Order not found"
    )

riders = []

@app.post("/api/riders")
def create_rider(name: str, capacity: int = 2):

    new_rider = {
        "id": str(uuid4()),
        "name": name,
        "capacity": capacity,
        "available": True,
        "latitude": 17.385,
        "longitude": 78.4867
    }

    riders.append(new_rider)

    return new_rider

@app.put("/api/riders/{rider_id}/location")
def update_rider_location(
    rider_id: str,
    latitude: float,
    longitude: float
):
    for rider in riders:
        if rider["id"] == rider_id:

            rider["latitude"] = latitude
            rider["longitude"] = longitude

            return {
                "message": "Location updated successfully",
                "rider": rider
            }

    raise HTTPException(
        status_code=404,
        detail="Rider not found"
    )
import math

@app.post("/api/orders/{order_id}/dispatch")
def dispatch_order(order_id: str):

    order = None

    for item in orders:
        if item["id"] == order_id:
            order = item
            break

    if order is None:
        raise HTTPException(
            status_code=404,
            detail="Order not found"
        )

    available_riders = [
        rider for rider in riders
        if rider["available"]
    ]

    if not available_riders:
        raise HTTPException(
            status_code=404,
            detail="No available riders"
        )

    def distance(rider):
        return math.sqrt(
            (rider["latitude"] - 17.385) ** 2 +
            (rider["longitude"] - 78.4867) ** 2
        )

    nearest_rider = min(
        available_riders,
        key=distance
    )

    nearest_rider["available"] = False

    order["rider_id"] = nearest_rider["id"]
    order["status"] = "ACCEPTED"

    return {
        "message": "Rider assigned successfully",
        "order": order,
        "rider": nearest_rider
    }
@app.post("/api/riders/{rider_id}/offers/{offer_id}/accept")
def accept_offer(rider_id: str, offer_id: str):

    order = next(
        (o for o in orders if o["id"] == offer_id),
        None
    )

    if order is None:
        raise HTTPException(
            status_code=404,
            detail="Rider not found"
        )

    order = next(
        (o for o in orders if o["id"] == offer_id),
        None
    )

    if order is None:
        raise HTTPException(
            status_code=404,
            detail="Order not found"
        )

    if order.get("rider_id") != rider_id:
        raise HTTPException(
            status_code=400,
            detail="This order is not assigned to this rider"
        )

    order["status"] = "ACCEPTED"

    return {
        "message": "Delivery offer accepted",
        "order": order
    }
@app.get("/api/orders/{order_id}/track")
async def track_order(order_id: str):

    order = next(
        (o for o in orders if o["id"] == order_id),
        None
    )

    if order is None:
        raise HTTPException(
            status_code=404,
            detail="Order not found"
        )

    async def event_stream():
        while True:
            current_order = next(
                (o for o in orders if o["id"] == order_id),
                None
            )

            if current_order is None:
                break

            data = {
                "order_id": order_id,
                "status": current_order["status"],
                "rider_id": current_order.get("rider_id"),
            }

            yield f"data: {json.dumps(data)}\n\n"

            if current_order["status"] in ["DELIVERED", "CANCELLED"]:
                break

            await asyncio.sleep(3)

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream"
    )
@app.get("/api/orders/{order_id}/eta")
def calculate_eta(order_id: str):

    order = next(
        (o for o in orders if o["id"] == order_id),
        None
    )

    if order is None:
        raise HTTPException(
            status_code=404,
            detail="Order not found"
        )

    rider_id = order.get("rider_id")

    if not rider_id:
        raise HTTPException(
            status_code=400,
            detail="No rider assigned yet"
        )

    rider = next(
        (r for r in riders if r["id"] == rider_id),
        None
    )

    if rider is None:
        raise HTTPException(
            status_code=404,
            detail="Rider not found"
        )

    restaurant_lat = 17.385
    restaurant_lon = 78.4867

    distance = math.sqrt(
        (rider["latitude"] - restaurant_lat) ** 2 +
        (rider["longitude"] - restaurant_lon) ** 2
    ) * 111

    speed = 20  # assumed speed in km/hour

    eta_minutes = (distance / speed) * 60

    return {
        "order_id": order_id,
        "distance_km": round(distance, 2),
        "estimated_time_minutes": round(eta_minutes, 2)
    }
import os

PAYMENT_SECRET = os.getenv(
    "PAYMENT_SECRET",
    "change-this-demo-secret"
)

processed_payments = set()

@app.post("/api/payments/webhook")
async def payment_webhook(request: Request):

    body = await request.body()

    signature = request.headers.get(
        "X-Payment-Signature", ""
    )

    expected_signature = hmac.new(
        PAYMENT_SECRET.encode(),
        body,
        hashlib.sha256
    ).hexdigest()

    if not signature or not hmac.compare_digest(
        signature, expected_signature
    ):
        raise HTTPException(
            status_code=401,
            detail="Invalid payment signature"
        )

    try:
        payment = json.loads(body)
    except json.JSONDecodeError:
        raise HTTPException(
            status_code=400,
            detail="Invalid JSON"
        )

    event_id = payment.get("event_id")
    order_id = payment.get("order_id")

    if not event_id or not order_id:
        raise HTTPException(
            status_code=400,
            detail="Missing event_id or order_id"
        )

    if event_id in processed_payments:
        return {"message": "Payment already processed"}

    order = next(
        (o for o in orders if o["id"] == order_id),
        None
    )

    if order is None:
        raise HTTPException(
            status_code=404,
            detail="Order not found"
        )

    status = payment.get("status")
 
    if status == "SUCCESS":
      order["payment_status"] = "PAID"
    elif status == "FAILED":
     order["payment_status"] = "FAILED"
    else:
     raise HTTPException(
        status_code=400,
        detail="Unknown payment status"
    )
    processed_payments.add(event_id)

    return {
        "message": "Payment webhook verified",
        "payment_status": order["payment_status"]
    }