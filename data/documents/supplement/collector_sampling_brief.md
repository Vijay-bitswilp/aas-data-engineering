# Collector sampling PoC brief

The January 15 demo needs an OpenTelemetry collector that routes trace samples from two test services into a shared exporter. Success means verifying a complete representative trace and using sampling to keep the staging export within its planned budget. The PoC builds on the Kubernetes staging setup and existing Docker image pipeline.
