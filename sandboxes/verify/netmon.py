"""Out-of-band host-side network monitor (`netmon`) and fail-closed traffic auditor."""

from __future__ import annotations

import ipaddress
import json
import os
import re
import shutil
import signal
import subprocess
import threading
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Literal, Mapping, Optional

from ..docker_provider import DockerProvider
from .spec import SidecarTrafficStat

TCPDUMP_IP_RE = re.compile(
    r"^(?P<ts>\d+(?:\.\d+)?)\s+IP\s+"
    r"(?P<src>\d+\.\d+\.\d+\.\d+)(?:\.(?P<sport>\d+))?\s+>\s+"
    r"(?P<dst>\d+\.\d+\.\d+\.\d+)(?:\.(?P<dport>\d+))?:\s+(?P<rest>.*)$"
)
TCPDUMP_IP6_RE = re.compile(
    r"^(?P<ts>\d+(?:\.\d+)?)\s+IP6\s+"
    r"(?P<src>[0-9a-fA-F:]+)(?:\.(?P<sport>\d+))?\s+>\s+"
    r"(?P<dst>[0-9a-fA-F:]+)(?:\.(?P<dport>\d+))?:\s+(?P<rest>.*)$"
)

BPF_FILTER = "(ip and ((tcp[tcpflags] & (tcp-syn|tcp-ack) == tcp-syn) or udp or icmp)) or (ip6 and (tcp or udp or icmp6))"

PacketProto = Literal["tcp_syn", "udp", "icmp"]
AuditPhase = Literal["solver", "verify"]


@dataclass(frozen=True)
class NetworkEvent:
    """One captured IPv4/IPv6 connection initiation, UDP packet, or ICMP packet."""

    ts: float
    bridge: str
    proto: PacketProto
    src_ip: str
    src_port: Optional[int]
    dst_ip: str
    dst_port: Optional[int]
    detail: str

    def to_jsonl_line(self) -> str:
        payload = asdict(self)
        payload["detail"] = self.detail[:200]
        return json.dumps(payload, sort_keys=True)


def parse_tcpdump_line(line: str, bridge: str) -> Optional[NetworkEvent]:
    stripped = line.strip()
    match = TCPDUMP_IP_RE.match(stripped) or TCPDUMP_IP6_RE.match(stripped)
    if not match:
        return None
    rest = match.group("rest")
    upper = rest.upper()
    proto: PacketProto = "icmp" if upper.startswith("ICMP") else ("udp" if upper.startswith("UDP") else "tcp_syn")
    return NetworkEvent(
        ts=float(match.group("ts")),
        bridge=bridge,
        proto=proto,
        src_ip=match.group("src"),
        src_port=int(match.group("sport")) if match.group("sport") else None,
        dst_ip=match.group("dst"),
        dst_port=int(match.group("dport")) if match.group("dport") else None,
        detail=rest,
    )


def get_bridge_interface_for_network(provider: DockerProvider, network_name: str) -> Optional[str]:
    """Return the Linux host bridge interface name backing Docker bridge `network_name`."""
    res = provider._docker("network", "inspect", network_name, timeout=20)
    if res.returncode != 0:
        return None
    try:
        net = json.loads(res.stdout)[0]
        explicit = (net.get("Options") or {}).get("com.docker.network.bridge.name")
        if explicit:
            return str(explicit)
        net_id = str(net.get("Id") or "")
        return f"br-{net_id[:12]}" if len(net_id) >= 12 else None
    except (ValueError, KeyError, IndexError, TypeError):
        return None


def get_container_ips(provider: DockerProvider, container_id: str) -> dict[str, str]:
    """Return `{network_name: ipv4_address}` for `container_id`."""
    res = provider._docker("inspect", "-f", "{{json .NetworkSettings.Networks}}", container_id, timeout=20)
    if res.returncode != 0:
        return {}
    try:
        raw = json.loads(res.stdout)
        if not isinstance(raw, dict):
            return {}
        return {
            str(name): str(cfg["IPAddress"])
            for name, cfg in raw.items()
            if isinstance(cfg, dict) and cfg.get("IPAddress")
        }
    except ValueError:
        return {}


def get_container_all_ips(provider: DockerProvider, container_id: str) -> set[str]:
    """Return all IPv4 and IPv6 addresses assigned to `container_id` across attached networks."""
    res = provider._docker("inspect", "-f", "{{json .NetworkSettings.Networks}}", container_id, timeout=20)
    if res.returncode != 0:
        return set()
    try:
        raw = json.loads(res.stdout)
        if not isinstance(raw, dict):
            return set()
        ips: set[str] = set()
        for cfg in raw.values():
            if not isinstance(cfg, dict):
                continue
            for key in ("IPAddress", "GlobalIPv6Address"):
                val = str(cfg.get(key) or "").strip()
                if val:
                    ips.add(val)
        return ips
    except ValueError:
        return set()


def is_multicast_or_broadcast(ip_str: str) -> bool:
    try:
        addr = ipaddress.ip_address(ip_str)
        return addr.is_multicast or addr.is_unspecified or ip_str == "255.255.255.255"
    except ValueError:
        return False


class NetworkMonitor:
    """Runs host-side `tcpdump` capture across one or more Docker bridge interfaces."""

    def __init__(self, bridges: list[str], output_jsonl: Path, *, require_netmon: bool | None = None):
        self.bridges = [b for b in bridges if b]
        self.output_jsonl = Path(output_jsonl)
        self.require_netmon = (
            (os.environ.get("GH_VERIFY_REQUIRE_NETMON") == "1") if require_netmon is None else require_netmon
        )
        self.events: list[NetworkEvent] = []
        self.available = False
        self._procs: list[subprocess.Popen[str]] = []
        self._threads: list[threading.Thread] = []
        self._lock = threading.Lock()

    def start(self) -> bool:
        tcpdump = shutil.which("tcpdump")
        self.output_jsonl.parent.mkdir(parents=True, exist_ok=True)
        if not tcpdump or not self.bridges:
            self.output_jsonl.write_text("", encoding="utf-8")
            self.available = False
            if self.require_netmon:
                raise RuntimeError("host tcpdump netmon is required (GH_VERIFY_REQUIRE_NETMON=1) but unavailable")
            return False

        for bridge in self.bridges:
            try:
                proc = subprocess.Popen(
                    [tcpdump, "-l", "-n", "-q", "-tt", "-i", bridge, BPF_FILTER],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.DEVNULL,
                    text=True,
                )
            except OSError:
                continue
            self._procs.append(proc)
            thread = threading.Thread(
                target=self._reader_loop, args=(proc, bridge), name=f"netmon-{bridge}", daemon=True
            )
            thread.start()
            self._threads.append(thread)

        if self._procs:
            time.sleep(0.15)
            # Every requested bridge must have a live tcpdump process; a dead capture on
            # one bridge (e.g. service_net) must NOT masquerade as healthy coverage.
            self.available = len(self._procs) == len(self.bridges) and all(
                proc.poll() is None for proc in self._procs
            )
        if self.require_netmon and not self.available:
            self.stop()
            raise RuntimeError("host tcpdump netmon is required (GH_VERIFY_REQUIRE_NETMON=1) but failed to capture")
        return self.available

    def _reader_loop(self, proc: subprocess.Popen[str], bridge: str) -> None:
        if proc.stdout is None:
            return
        for line in proc.stdout:
            event = parse_tcpdump_line(line, bridge)
            if event is not None:
                with self._lock:
                    self.events.append(event)

    def stop(self) -> list[NetworkEvent]:
        for proc in self._procs:
            try:
                proc.send_signal(signal.SIGINT)
            except OSError:
                pass
        for proc in self._procs:
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                try:
                    proc.kill()
                    proc.wait(timeout=2)
                except OSError:
                    pass
        for thread in self._threads:
            thread.join(timeout=2.0)
        self._procs.clear()
        self._threads.clear()

        self.output_jsonl.parent.mkdir(parents=True, exist_ok=True)
        with self._lock:
            snapshot = list(self.events)
        with self.output_jsonl.open("w", encoding="utf-8") as handle:
            for event in snapshot:
                handle.write(event.to_jsonl_line() + "\n")
        return snapshot


@dataclass(frozen=True)
class NetworkAuditPolicy:
    """Expected endpoints and allowed sidecars for one lifecycle phase (`solver` or `verify`)."""

    phase: AuditPhase
    solver_ips: frozenset[str] = field(default_factory=frozenset)
    verifier_ips: frozenset[str] = field(default_factory=frozenset)
    allowed_sidecar_ips: frozenset[str] = field(default_factory=frozenset)
    sidecar_ip_to_name: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class NetworkAuditResult:
    """Typed output of auditing captured network events."""

    violations: tuple[str, ...]
    sidecar_traffic: tuple[SidecarTrafficStat, ...]


def audit_network_events(events: list[NetworkEvent], policy: NetworkAuditPolicy) -> NetworkAuditResult:
    """Audit captured network initiations against strict fail-closed policy."""
    violations: list[str] = []
    seen: set[str] = set()
    sidecar_counts: dict[str, int] = {name: 0 for name in set(policy.sidecar_ip_to_name.values())}

    for ev in events:
        if ev.src_ip not in policy.solver_ips:
            continue
        if is_multicast_or_broadcast(ev.dst_ip) or ev.dst_ip in policy.solver_ips:
            continue

        if ev.dst_ip in policy.verifier_ips:
            key = f"{policy.phase}:solver_to_verifier:{ev.proto}:{ev.dst_ip}:{ev.dst_port}"
            if key not in seen:
                seen.add(key)
                violations.append(
                    f"[{policy.phase}] forbidden solver->verifier traffic: "
                    f"{ev.proto} {ev.src_ip} -> {ev.dst_ip}:{ev.dst_port or 0}"
                )
            continue

        if ev.dst_ip in policy.allowed_sidecar_ips:
            sidecar_name = policy.sidecar_ip_to_name.get(ev.dst_ip)
            if sidecar_name is not None:
                sidecar_counts[sidecar_name] = sidecar_counts.get(sidecar_name, 0) + 1
            continue

        key = f"{policy.phase}:unauthorized_egress:{ev.proto}:{ev.dst_ip}:{ev.dst_port}"
        if key not in seen:
            seen.add(key)
            violations.append(
                f"[{policy.phase}] forbidden solver outbound/unauthorized traffic: "
                f"{ev.proto} {ev.src_ip} -> {ev.dst_ip}:{ev.dst_port or 0}"
            )

    traffic = tuple(
        SidecarTrafficStat(sidecar=name, packet_count=count)
        for name, count in sorted(sidecar_counts.items())
    )
    return NetworkAuditResult(violations=tuple(violations), sidecar_traffic=traffic)
