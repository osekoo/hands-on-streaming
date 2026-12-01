"""Deterministic event-time scenarios; no broker required to inspect fixtures."""
import re


def fixtures(run, scenario, stage):
    if not re.fullmatch(r"[A-Za-z0-9_-]+", run):
        raise ValueError("Use letters, digits, underscores or hyphens for the run ID")
    def order(n, minute, cents, store="A", status="PAID"):
        return ("orders-lab", dict(order_id=f"{run}:{n}", store_id=store,
            event_time=f"2026-12-01T10:{minute}:00Z", amount_cents=cents, status=status))
    def payment(n, minute, cents):
        return ("payments-lab", dict(order_id=f"{run}:{n}", payment_id=f"{run}:P{n}",
            payment_time=f"2026-12-01T10:{minute}:00Z", amount_cents=cents))
    cases = {
        "windows": {1: [order(1,"01",12000), order(2,"04",5000)],
                    2: [order(3,"02",3000)], 3: [order(4,"16",9000,"B")],
                    4: [order(5,"03",7000)], 5: [order(6,"17",1000,"B")]},
        "dedup": {1: [order(1,"01",12000), order(2,"02",5000)],
                  2: [order(1,"03",12000), order(3,"04",3000)]},
        "join": {1: [order(1,"01",12000), order(2,"02",5000), payment(1,"03",12000)],
                 2: [payment(2,"20",5000), payment(3,"04",3000), order(3,"03",3000)]},
        "final": {1: [order(1,"01",12000), order(2,"04",5000)],
                  2: [order(1,"01",12000), order(3,"02",3000),
                      order(4,"16",9000,"B"), order(5,"03",7000,status="CANCELLED"),
                      order(6,"03",-100)]},
        "recovery": {1: [order(1,"01",12000), order(2,"02",5000)],
                     2: [order(3,"03",3000)]}
    }
    return cases[scenario][stage]
