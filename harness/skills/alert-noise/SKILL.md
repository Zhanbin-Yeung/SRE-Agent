---
name: alert-noise
description: Tells alerts that fire on their own in this environment from alerts of an incident. Use on every batch of new alerts, before a Ticket is opened on it.
---

# Alert noise

## How to use

1. Run `scripts/check.py` with the batch, the alerts of the five minutes before it that no Ticket took, and what the
   telemetry shows now, as JSON on stdin.
2. `"noise": true`: ignore the batch, and run the script once more two minutes later with the telemetry of then. A
   fault's first alerts can fire before the telemetry under them has moved.
3. `"noise": false`: the batch is a candidate for a Ticket. When `signs` is not empty, the alerts look like noise but
   the telemetry shows what noise does not do: treat the batch as new work.

Use the script's answer as it is: do not stretch the rule to alerts it does not cover.

## What noise is here

- frontend's and frontend-proxy's p99 响应时间告警, p99 响应时间突增告警 at any value
- any service's p99 响应时间告警, p99 响应时间突增告警, 响应时间告警 under 2x its threshold

A batch is noise when every alert in it is one of these, with no error, call-count or severe latency alert in it or
among the earlier ones.

## What noise does not do

No sign is known yet: the alerts alone decide.

## Why

Written by hand from replays of the training events. frontend's and frontend-proxy's p99 latency alerts fire with nothing wrong, often past twice their thresholds. On the other services, and for frontend's average latency, the latency alerts that fired with nothing wrong were under twice their thresholds, while a fault that showed only latency mostly went past twice. The price is a fault whose only symptom is a mild latency rise.
