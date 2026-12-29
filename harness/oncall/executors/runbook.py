"""The runbook: what is done about a diagnosis in this environment, and the only commands the mitigation Executor
may run.

Which action is taken is not decided here: the session worker chooses it from the incident's evidence
(executors/session_worker.py, task `mitigate`), reading this runbook as a reference (`reference`: what each action
does to the diagnosed service, its risk, how it is undone, how soon it should show, and how the kind of fault is
repaired by hand). A table from fault type to a fixed order of actions decided this before; it could not use what
the investigation found (what the telemetry shows about the service, what an action already did on this incident,
what was done on an earlier one like it). What stays in code is the boundary (`build`): an action is one of CHOICES,
acts on the diagnosed service only, and is never chosen from a
record of how a fault was injected or from the cluster's state (here those are the injection itself: an action
picked by looking would prove nothing about the diagnosis). So after a wrong diagnosis an action changes nothing
that matters and the alerts do not recover: whether they recover after it stays a check of the diagnosis.

The shop is the OpenTelemetry Demo on a kind cluster in the `otel-demo` namespace. The actions:

    flag_off           a feature flag is a release switch: the diagnosed service's switches are written back to
                       their declared definitions, the other services' left alone (oncall/vm/flags.py); a rollback
                       of the switch, not a fix of the code
    flag_off_restart   the same and then a restart, for the services whose process keeps the fault after its
                       switch is back
    restart            `kubectl rollout restart` of the deployment: leaks, stuck processes, crash loops
    scale              `kubectl scale`: one more replica against load, or the declared number back when the
                       replicas were taken away
    config             the diagnosed service's Deployment spec and Service ports put back to the chart's declared
                       ones (oncall/vm/restore.py), whatever they are now: a rollback of a bad change to it
    unfault            the injected faults acting on the diagnosed service removed: every Chaos Mesh object whose
                       selector is that service, whatever its kind (oncall/vm/restore.py). This simulation's
                       stand-in for "take back what was done to this service" (a network rule, a proxy, a pod
                       killer the platform team removes); it needs the service right, not the fault type, which is
                       what the alerts can tell apart least, so it repairs more here than a real platform's fix
                       would. After a wrong service it finds nothing to remove
    escalate           a person, told how the fault is repaired by hand and whether that repair was seen
                       to work here, so the person does not start from nothing

An action that can be undone exactly carries its `undo_commands` (the switches' earlier definitions, the earlier
replica count, spec or fault objects are saved by the action itself). That is what makes it eligible to run without asking; whether it
does is the Policy's standing Mandate (policy.auto_actions), not the runbook's.

Every command is built from a template below with a service name checked against the known deployments; nothing
else can be run (the sandbox: a namespace and a whitelist). In rehearsal the kubectl commands carry
`--dry-run=client`, the flag write is replaced by showing the declared definitions and the scripts' writes by their
`--dry-run`, so a rehearsal touches nothing.

The repair notes and which services need the restart come from how the case pipeline's own reverts behaved on this
shop (asked of the session that ran it); `seen` marks a repair that is the revert's own operation and worked each
time, the others follow from how the platform works and were not tried here.
"""
import re
from dataclasses import dataclass, field

NAMESPACE = "otel-demo"
REMOTE = "~/oncall"                 # where oncall/vm installs its scripts on the VM, and where an action saves
REPLICAS = 1                        # its way back; every deployment of the shop declares one replica
# How long after an action its effect should show in the alerts: environment data, as measured on the live shop
# (after a switch or a removed injection, the slowest alerts took over 7 minutes to recover: callers' retries and
# queues drain, and the rule needs clean minutes). After that, a Ticket whose alerts have not recovered is looked
# at again: the action did not show.
SETTLE_MIN = {"flag_off": 10, "flag_off_restart": 10, "restart": 10, "scale": 10, "config": 10, "unfault": 10}
# What each action risks and how it is undone, said with the proposal: a person approves an action knowing both
# (incident practice: a mitigation is offered with its risk, blast radius and way back).
RISK = {"flag_off": "只改这个服务的功能开关，其余服务和其余开关不受影响；开关本来就是默认值时没有任何变化",
        "flag_off_restart": "只改这个服务的功能开关；随后的滚动重启不改配置和版本，该部署只有一个副本时，"
                            "重启的几十秒内它的请求会失败",
        "restart": "滚动重启不改配置和版本；该部署只有一个副本时，重启的几十秒内它的请求会失败",
        "scale": "只改这个部署的副本数，现有实例不受影响",
        "config": "只改这个服务的部署和 Service，把它们恢复为声明的配置；部署会滚动更新，只有一个副本时更新的几十秒内它的请求会失败；"
                  "配置本来就是声明值时没有任何变化",
        "unfault": "只删除作用在这个服务上的注入；服务判断错了就找不到可删的对象，什么都不变"}
UNDO = {"flag_off": "把该服务的开关写回操作前的内容即可撤销（操作前的内容已保存）",
        "flag_off_restart": "开关可以写回操作前的内容；重启不能撤销，也不需要撤销",
        "restart": "重启本身不能撤销，也不需要撤销",
        "scale": "把副本数改回操作前的值即可撤销（操作前的值已保存）",
        "config": "把部署和 Service 写回操作前的配置即可撤销（操作前的配置已保存）",
        "unfault": "把删除的注入对象重新创建即可撤销（已保存），但那等于把故障放回去"}
DEPLOYMENTS = ("accounting", "ad", "astronomy-db", "cart", "checkout", "currency", "email", "flagd",
               "fraud-detection", "frontend", "frontend-proxy", "image-provider", "kafka", "load-generator",
               "payment", "product-catalog", "quote", "recommendation", "shipping", "valkey-cart")

# The Demo's fault flags by service: a service's release switches, the first thing rolled back when the service
# itself is the root cause of an application-level fault. The homepage flood's switch is read by the load
# generator and floods the frontend, so it is both services' switch.
FLAGS = {"payment": ("paymentFailure",), "cart": ("cartFailure", "failedReadinessProbe"),
         "ad": ("adFailure", "adManualGc", "adHighCpu"), "product-catalog": ("productCatalogFailure",
                                                                            "productCatalogLockContention"),
         "email": ("emailMemoryLeak",), "recommendation": ("recommendationCacheFailure",),
         "shipping": ("intlShippingSlowdown",), "frontend": ("loadGeneratorFloodHomepage",),
         "load-generator": ("loadGeneratorFloodHomepage",),
         "kafka": ("kafkaQueueProblems",), "image-provider": ("imageSlowLoad",)}
# Services whose process keeps the fault after its switch is back (connections it goes on retrying, memory or a
# cache it has already filled): the switch alone leaves them degraded, so flag_off restarts them too.
RESTART_AFTER = ("cart", "email", "recommendation")
NODE = ("nodeDown", "nodeCpuHigh", "nodeMemoryOOM")
# What the session worker may choose (propose_action), as it reads them; `build` makes each into commands.
CHOICES = {
    "flag_off": "roll the diagnosed service's feature flags back to their declared definitions (a rollback of a "
                "release switch, not a fix of the code); a service whose process keeps the fault after its switch "
                "is back (" + ", ".join(RESTART_AFTER) + ") is restarted after it",
    "restart": "a rolling restart of the diagnosed service's deployment (a new process: leaks, stuck processes)",
    "scale_out": f"one more replica of the diagnosed service ({REPLICAS} declared); in this shop a gRPC service's "
                 "callers keep their connections to the pod they have, so its new replica gets little traffic",
    "replicas_back": f"the diagnosed service's replica count back to the declared {REPLICAS}",
    "config": "the diagnosed service's Deployment spec and Service ports put back to the chart's declared ones, "
              "whatever they are now (a rollback of a bad change to it; nothing changes when they are the declared "
              "ones already)",
    "unfault": "every injected fault acting on the diagnosed service removed, whatever its kind (this simulation's "
               "stand-in for the platform team taking back what was done to the service: a network rule, a proxy, a "
               "pod killer); after a wrong service there is nothing to remove",
    "escalate": "a person, told why and how this kind of fault is repaired by hand",
}
# How a fault is repaired by hand, by fault type: (the repair, seen to work here). In the reference the one
# choosing reads, and said with an escalation.
REPAIR = {
    "resourceLimitMisconfig": ("把 {s} 部署的资源限制恢复为声明的值；只重启或扩容无效", True),
    "podPendingUnschedulable": ("把 {s} 部署的资源请求和发布策略恢复为声明的值；重启和扩容无效，新实例同样调度不上", True),
    "loadBalancerFailure": ("把 {s} 的 Service（访问入口的端口）恢复为声明的值；重启和扩容无效，问题不在实例上", True),
    "podCrashLoop": ("新版本一启动就崩溃，问题在部署的配置里：把 {s} 部署的启动命令和配置恢复为声明的值；重启无效", True),
    "podRestartFlapping": ("有来源在不断终止 {s} 的实例：找到并停止它；重启无效", True),
    "redisUnavailable": ("{s} 恢复后，调用它的服务可能还握着失效的连接：调用方的告警不恢复时重启调用方", True),
    "diskIOHigh": ("解除 {s} 磁盘读写的阻塞；解除后依赖它的调用方可能一直卡住，需要再重启 {s}", True),
    "networkDelay": ("替换 {s} 出问题的实例（重启）；网络层的故障源还在时，新实例可能同样受影响", False),
    "networkLoss": ("替换 {s} 出问题的实例（重启）；网络层的故障源还在时，新实例可能同样受影响", False),
    "rateLimiting": ("替换 {s} 出问题的实例（重启）；限流的来源还在时，新实例可能同样受影响", False),
    "dbNetworkLatency": ("重启数据库实例 {s} 本身；重启调用它的服务无效", False),
    "podFailure": ("删除 {s} 的故障实例让它重建；恢复后调用方可能还握着失效的连接，其告警不恢复时重启调用方", False),
    "networkPolicyIsolation": ("解除 {s} 上的网络隔离；解除后调用方可能还握着失效的连接，其告警不恢复时重启调用方", False),
    "nodeDown": ("这是节点层面的问题：重启或扩容该节点上的应用无效，需要处理节点 {s} 本身", False),
    "nodeCpuHigh": ("这是节点层面的问题：重启或扩容该节点上的应用只能碰运气，需要处理节点 {s} 本身", False),
    "nodeMemoryOOM": ("这是节点层面的问题：重启或扩容该节点上的应用只能碰运气，需要处理节点 {s} 本身", False),
}


@dataclass
class Action:
    kind: str                       # flag_off / flag_off_restart / restart / scale / config / unfault / escalate
    service: str
    description: str                # for the person, in Chinese
    commands: list = field(default_factory=list)      # what runs for real
    rehearsal: list = field(default_factory=list)     # what runs in rehearsal (touches nothing)
    undo_commands: list = field(default_factory=list)  # what takes it back exactly; empty: it cannot be
    reason: str = ""                # for escalate: why no action
    risk: str = ""                  # what the action risks here, for the person
    undo: str = ""                  # how it is undone

    def __post_init__(self):
        self.risk, self.undo = self.risk or RISK.get(self.kind, ""), self.undo or UNDO.get(self.kind, "")

    @property
    def settle_ms(self):
        """When the action's effect should have shown; 0 for an escalation."""
        return int(SETTLE_MIN.get(self.kind, 0) * 60_000)


def _service(name):
    n = re.sub(r"^(service|pod|node|deployment):(?:[^/]+/)?", "", str(name).strip()).lower()
    n = re.sub(r"-[0-9a-f]{5,10}-[a-z0-9]{5}$", "", n)
    n = re.sub(r"-\d+$", "", n)
    return n if n in DEPLOYMENTS else ""


def _k():
    return f"kubectl -n {NAMESPACE}"


def _flags(service):
    names = " ".join(FLAGS[service])
    saved = f"{REMOTE}/undo/flags-{service}.json"
    restore = f"python3 {REMOTE}/flags.py restore {names} --save {saved}"
    show = f"python3 {REMOTE}/flags.py show {names}"
    # the Demo names its switches after the faults they inject (paymentFailure): a name in what the person and the
    # workers read would say what was injected, which no real switch does, so only the commands carry the names
    what = f"把 {service} 的 {len(FLAGS[service])} 个功能开关回滚到声明的默认值"
    if service in RESTART_AFTER:
        restart = f"{_k()} rollout restart deploy/{service}"
        return Action("flag_off_restart", service, f"{what}，然后重启 {service}（它的进程在开关回滚后仍留着故障状态）。",
                      commands=[restore, restart], rehearsal=[show, restart + " --dry-run=client"])
    return Action("flag_off", service, what + "。", commands=[restore], rehearsal=[show],
                  undo_commands=[f"python3 {REMOTE}/flags.py put {saved}"])


def _restart(service):
    cmd = f"{_k()} rollout restart deploy/{service}"
    return Action("restart", service, f"重启 {service} 的部署（rollout restart）。",
                  commands=[cmd], rehearsal=[cmd + " --dry-run=client"])


def _scale(service, replicas, description):
    saved = f"{REMOTE}/undo/replicas-{service}"
    scale = f"{_k()} scale deploy/{service} --replicas={replicas}"
    return Action("scale", service, description,
                  commands=[f"mkdir -p {REMOTE}/undo && {_k()} get deploy/{service} -o jsonpath='{{.spec.replicas}}' "
                            f"> {saved} && {scale}"],
                  rehearsal=[scale + " --dry-run=client"],
                  undo_commands=[f"{_k()} scale deploy/{service} --replicas=$(cat {saved})"])


def _script(kind, service, args, description):
    """An action run by oncall/vm/restore.py: it saves what it changes, so it can be undone exactly."""
    saved = f"{REMOTE}/undo/{kind}-{service}.json"
    cmd = f"python3 {REMOTE}/restore.py {kind} {service}{args}"
    return Action(kind, service, description, commands=[f"{cmd} --save {saved}"], rehearsal=[f"{cmd} --dry-run"],
                  undo_commands=[f"python3 {REMOTE}/restore.py put {saved}"])


def _config(service):
    return _script("config", service, "", f"把 {service} 的部署和 Service 恢复为声明的配置（chart 里声明的值）。")


def _unfault(service):
    return _script("unfault", service, "",
                   f"解除作用在 {service} 上的注入（删除选中 {service} 的所有注入对象，不论哪一类；"
                   f"模拟环境里代替平台团队撤回对这个服务做过的改动）。")


def _person(service, fault, why, reason):
    """A person, told how the fault is repaired by hand when the runbook knows."""
    repair, seen = REPAIR.get(fault, ("", False))
    text = why
    if repair:
        text += (f"手册里的修法：{repair.format(s=service)}"
                 f"（{'这一修法在本环境恢复过这类故障' if seen else '这一修法按平台机制推断，未在本环境验证'}）。")
    return Action("escalate", service, text, reason=reason)


class NotApplicable(ValueError):
    """A chosen action that cannot act on this diagnosis; the message says why, for the one who chose it."""


def build(choice, component, fault_type, why=""):
    """The Action for `choice` on the diagnosis (the service and fault type it rests on), or NotApplicable. The
    service is the diagnosis's, never the chooser's: an action acts on what was diagnosed."""
    service, fault = _service(component), str(fault_type or "")
    if choice not in CHOICES:
        raise NotApplicable(f"no action {choice!r}: one of {', '.join(CHOICES)}")
    if choice == "escalate":
        return _person(service or str(component), fault, why or "需要人处理。", why or "chosen")
    if fault in NODE:
        raise NotApplicable(f"{fault} is a node's fault: no action here acts on a node; escalate")
    if not service:
        raise NotApplicable(f"{component} is not a deployment of the shop: no action here acts on it; escalate")
    if choice == "flag_off":
        if service not in FLAGS:
            raise NotApplicable(f"{service} has no feature flags")
        return _flags(service)
    if choice == "restart":
        return _restart(service)
    if choice == "scale_out":
        return _scale(service, REPLICAS + 1, f"把 {service} 扩到 {REPLICAS + 1} 个副本。")
    if choice == "replicas_back":
        return _scale(service, REPLICAS, f"把 {service} 的副本数恢复为声明的 {REPLICAS} 个。")
    if choice == "config":
        return _config(service)
    return _unfault(service)


def reference(component, fault_type):
    """The runbook as the one choosing reads it, for this diagnosis: each action, what it would do here or why it
    cannot, its risk, how it is undone and how soon it should show; and how the kind of fault is repaired by hand."""
    service, fault = _service(component) or str(component), str(fault_type or "")
    actions = []
    for choice, does in CHOICES.items():
        row = {"action": choice, "does": does}
        try:
            a = build(choice, component, fault)
        except NotApplicable as exc:
            actions.append(row | {"applies": False, "why_not": str(exc)})
            continue
        if choice != "escalate":
            row |= {"here": a.description, "risk": a.risk, "undo": a.undo, "undone_exactly": bool(a.undo_commands),
                    "settles_in_min": SETTLE_MIN.get(a.kind, 0)}
        actions.append(row | {"applies": True})
    repair, seen = REPAIR.get(fault, ("", False))
    return {"diagnosis": f"{service} ({fault or 'no fault type'})", "actions": actions,
            "repaired_by_hand": ({"how": repair.format(s=service), "seen_to_work_here": seen} if repair else
                                 "the runbook has no note for this kind of fault"),
            "note": "An action acts on the diagnosed service only. Whether it runs at once or is put to the person "
                    "is the Policy's; the alerts recovering within its settle time is what shows it worked."}
