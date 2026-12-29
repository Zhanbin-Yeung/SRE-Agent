"""AIOps2025's fault-type vocabulary: the 18 types the dataset is built from, each with one line saying what the fault
is. The agent sees them only after it submits, to map its own diagnosis onto the dataset's names (the way OpenRCA lists
candidate reasons). They name the possible types, never a case's answer, and say nothing about how a fault shows in
this dataset's data."""

FAULT_TYPES = ["cpu stress", "memory stress", "jvm cpu", "jvm gc", "jvm latency", "jvm exception", "network delay",
               "network loss", "network corrupt", "dns error", "target port misconfig", "code error", "pod failure",
               "pod kill", "node cpu stress", "node memory stress", "node disk fill", "io fault"]
# what the fault is (the injection's mechanism, as fault injectors document it); no component names
FAULT_TYPE_DESCRIPTIONS = {
    "cpu stress": "CPU stress is applied to the container.",
    "memory stress": "Memory stress is applied to the container.",
    "jvm cpu": "Injected code raises CPU use inside the Java application.",
    "jvm gc": "Injected code makes the JVM run garbage collection over and over.",
    "jvm latency": "Injected code delays one method of the Java application, so calls through it get slower.",
    "jvm exception": "Injected code makes one method of the Java application throw exceptions, so calls through it fail.",
    "network delay": "Packets on the affected connections are delayed.",
    "network loss": "A share of the packets on the affected connections are dropped.",
    "network corrupt": "Packets on the affected connections are corrupted in transit, fail checksums and must be resent.",
    "dns error": "DNS lookups made by the affected service fail, so it cannot resolve the services it calls.",
    "target port misconfig": "The Kubernetes Service points to a wrong container port, so connections to it are refused "
                             "or fail.",
    "code error": "A faulty version of the service's code is deployed, so some requests fail inside the application.",
    "pod failure": "The pod becomes unavailable.",
    "pod kill": "The pod is killed.",
    "node cpu stress": "CPU stress is applied to a whole node, affecting every pod on it.",
    "node memory stress": "Memory stress is applied to a whole node, affecting every pod on it.",
    "node disk fill": "The node's disk is filled up.",
    "io fault": "File reads and writes of a storage process are delayed or fail.",
}
