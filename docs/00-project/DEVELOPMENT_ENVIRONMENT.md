# DevOps Jarvis — Development Environment

## Purpose

This document records the verified local development environment used to build DevOps Jarvis.

It should be updated whenever a foundational development tool or runtime changes.

---

## Host / Linux Environment

| Component | Version / Value |
|---|---|
| Operating System | Ubuntu 26.04 LTS |
| WSL Kernel | 6.18.33.2-microsoft-standard-WSL2 |
| Architecture | x86_64 |
| CPU | 8 cores |
| RAM | 3.7 GiB |
| Swap | 1.0 GiB |

---

## Development Tools

| Tool | Version |
|---|---:|
| Python | 3.14.4 |
| pip | 25.1.1 |
| Git | 2.53.0 |
| Docker | 29.1.3 |
| Docker Compose | 2.40.3 |
| kubectl | 1.36.3 |
| Kustomize | 5.8.1 |
| Minikube | 1.38.1 |

---

## Python Environment

The project uses a Python virtual environment.

Location:

```text
~/devops-jarvis/.venv