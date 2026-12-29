"""Our cases' fault-type vocabulary: the types the case generator injects (casegen/pipeline/fault_catalog.yaml,
`fault_type.l3`; named after RCA100's taxonomy where it has the type), each with one line saying what the fault is
and, where two types are easily taken for each other, what sets it apart: a type names the root cause, not its
consequences (a leak that ends in restarts is the leak). The lines follow how each fault is injected. The agent sees
them only after it submits, to map its own diagnosis onto these names (as for AIOps2025). They name the possible
types, never a case's answer. A test checks that every answer key's type is in this list."""

FAULT_TYPE_DESCRIPTIONS = {
    "cacheBreakdown": "The service's own cache breaks: lookups miss and the cache keeps growing instead of serving hits.",
    "codeDefect": "A specific code path of the service is broken: the requests that reach it (one operation, or one "
                  "kind of item) fail every time with an application error.",
    "cpuFullLoad": "A process inside the service's container uses up the container's CPU.",
    "dbNetworkLatency": "The network between the service and its database is slowed, so its queries take longer although "
                        "the database itself is fine.",
    "fullGC": "The JVM runs full garbage collections over and over, pausing the application.",
    "httpError5xx": "A service fails a share of the calls it receives with server errors, and nothing more specific is "
                    "known about why: the general type for 'it returns errors'.",
    "loadBalancerFailure": "The service's routing is misconfigured (its selector or target port matches no pod), so calls "
                           "to it are refused although its pods are healthy.",
    "memoryPressure": "The application leaks memory (outside a cache) until it runs out of memory.",
    "networkDelay": "Network packets to and from the service are delayed: calls take longer in transit while the "
                    "service handles them as fast as before.",
    "networkLoss": "A share of the network packets to and from the service is dropped, so calls to it stall on "
                   "retransmissions and some time out.",
    "networkPolicyIsolation": "A network policy blocks traffic to or from the service: it keeps running and stays ready, "
                              "but calls cannot reach it.",
    "nodeCpuHigh": "A process on the node uses up the node's CPU, slowing every pod on that node.",
    "nodeDown": "The node stops working, and the pods on it with it.",
    "nullPointerException": "One of the application's methods throws null pointer exceptions (Java NullPointerException), "
                            "so the calls through it fail.",
    "podCrashLoop": "A new version of the deployment crashes on start, so its new pods restart in a loop.",
    "podFailure": "A pod of the service fails for a while (its containers stop) and then recovers.",
    "podPendingUnschedulable": "New pods of the deployment cannot be placed on any node (not enough resources) and stay "
                               "pending.",
    "podRestartFlapping": "A pod is killed or restarted from outside again and again, not because of its own memory, "
                          "cache or a bad version.",
    "rateLimiting": "Calls to a dependency are rate-limited, so part of them are rejected as too many requests.",
    "redisUnavailable": "The service's cache or key-value store (Redis, Valkey) cannot be reached or does not answer.",
    "replicaScaleDown": "The deployment is scaled down to fewer replicas, or to none; no pod fails.",
    "resourceLimitMisconfig": "The deployment's CPU or memory limits are set too low, so its pods are throttled or killed "
                              "by their own limits.",
    "slowResource": "The service itself handles requests slowly (time spent inside its own handler), with no network "
                    "delay and no slow dependency.",
    "slowSQL": "The database itself is slow: queries wait on locks or run long inside the database.",
    "trafficSurge": "Incoming traffic to the service rises far above normal.",
}
FAULT_TYPES = list(FAULT_TYPE_DESCRIPTIONS)
