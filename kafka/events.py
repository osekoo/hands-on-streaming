from datetime import datetime, timezone
from uuid import uuid4
import random


def order(rng: random.Random) -> dict:
    return {
        'order_id': str(uuid4()),
        'store_id': rng.choice(['A', 'B', 'C']),
        'event_time': datetime.now(timezone.utc).isoformat(timespec='milliseconds').replace('+00:00', 'Z'),
        'amount_cents': rng.randint(500, 20000),
        'status': rng.choice(['PAID', 'PAID', 'PAID', 'CANCELLED']),
    }
