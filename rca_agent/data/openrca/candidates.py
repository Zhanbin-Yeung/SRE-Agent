"""OpenRCA's candidate root-cause reasons and components per system, as the benchmark gives them to every agent (the
`cand` blocks of repos/OpenRCA/rca/baseline/rca_agent/prompt/basic_prompt_<system>.py). They are part of the task,
not of any case's answer. The official evaluation compares strings exactly, so an answer must use these spellings.

Both are shown in every question (data/openrca/__init__.py), as the benchmark specifies, unlike AIOps2025 where the
fault types appear only in the labelling step after submitting; the reasons are also that step's vocabulary here, and
the components put an answered entity into the official spelling.
"""

REASONS = {
    "bank": ["high CPU usage", "high memory usage", "network latency", "network packet loss", "high disk I/O read usage",
             "high disk space usage", "high JVM CPU load", "JVM Out of Memory (OOM) Heap"],
    "market": ["container CPU load", "container memory load", "container network packet retransmission",
               "container network packet corruption", "container network latency", "container packet loss",
               "container process termination", "container read I/O load", "container write I/O load", "node CPU load",
               "node CPU spike", "node memory consumption", "node disk read I/O consumption",
               "node disk write I/O consumption", "node disk space consumption"],
    "telecom": ["CPU fault", "network delay", "network loss", "db connection limit", "db close"],
}

_MARKET_SERVICES = ["frontend", "shippingservice", "checkoutservice", "currencyservice", "adservice", "emailservice",
                    "cartservice", "productcatalogservice", "recommendationservice", "paymentservice"]

COMPONENTS = {
    "bank": ["apache01", "apache02", "Tomcat01", "Tomcat02", "Tomcat04", "Tomcat03", "MG01", "MG02", "IG01", "IG02",
             "Mysql01", "Mysql02", "Redis01", "Redis02"],
    "market": ([f"node-{i}" for i in range(1, 7)]
               + [p for s in _MARKET_SERVICES for p in (f"{s}-0", f"{s}-1", f"{s}-2", f"{s}2-0")]
               + _MARKET_SERVICES),
    "telecom": ([f"os_{i:03d}" for i in range(1, 23)] + [f"docker_{i:03d}" for i in range(1, 9)]
                + [f"db_{i:03d}" for i in range(1, 14)]),
}


def family(system):
    """market1 / market2 -> market: both cloudbeds share one candidate list."""
    return system.rstrip("12")
