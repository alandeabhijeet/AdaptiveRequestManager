"""Business/service layer of a typical app. Only the @Adaptive.track decorators touch the library."""
import asyncio
import hashlib
from typing import Dict

from adaptive import Adaptive

USERS: Dict[int, dict] = {i: {"id": i, "name": f"user-{i}", "email": f"user{i}@example.com"} for i in range(1, 101)}


class ExternalServiceDown(Exception):
    pass


class ExternalState:
    """Simulates the health of a third-party API (toggled by /admin in the app)."""
    down: bool = False


@Adaptive.track("database")
async def select_user(user_id: int) -> dict | None:
    await asyncio.sleep(0.01)  # pretend DB round-trip
    return USERS.get(user_id)


@Adaptive.track("database")
async def select_orders(user_id: int) -> list[dict]:
    await asyncio.sleep(0.02)
    return [{"order_id": user_id * 100 + n, "total": 10.0 * n} for n in range(1, 4)]


async def cache_get(key: str) -> None:
    # Not tracked: redis is not a dependency category the library acts on.
    await asyncio.sleep(0.002)
    return None


@Adaptive.track("external")
async def charge_payment(amount: float) -> dict:
    await asyncio.sleep(0.03)
    if ExternalState.down:
        raise ExternalServiceDown("payment gateway unavailable")
    return {"status": "charged", "amount": amount}


@Adaptive.optional(fallback_factory=list)
@Adaptive.track("external")
async def recommend_products(user_id: int) -> list[dict]:
    """Nice-to-have personalisation (e.g. an AI ranking call); skipped when degraded."""
    await asyncio.sleep(0.08)
    return [{"product_id": user_id * 10 + n} for n in range(3)]


@Adaptive.track("cpu")
def hash_password(password: str) -> str:
    digest = password.encode()
    for _ in range(20_000):
        digest = hashlib.sha256(digest).digest()
    return digest.hex()
