# DevOps Jarvis

**Autonomous AI DevOps Platform**

DevOps Jarvis is an enterprise-oriented AI platform designed to understand natural-language DevOps and infrastructure requests, plan and execute operations through specialized agents, enforce deterministic security and policy controls, observe infrastructure, assist with incident response, and continuously improve through feedback.

## Project Status

**Current phase:** Foundation  
**Current milestone:** Development Environment & Repository Foundation  
**Application code:** Not started

## Core Principle

> **BUILD SMALL WITHOUT THINKING SMALL.**

The implementation will proceed through small, testable vertical slices while preserving the complete long-term architecture.

The LLM may reason and propose actions, but deterministic controls must govern authorization, risk, policy, execution, secrets, auditability, and rollback.

## Architecture

The authoritative architecture is the project's existing DevOps Jarvis HLD and detailed architecture documentation.

The repository documentation will progressively translate the HLD into implementable LLDs and tested capabilities.

## Development Approach

Each milestone follows:

1. Understand
2. Design
3. Implement
4. Test
5. Break
6. Debug
7. Harden
8. Document
9. Review
10. Improve

## Repository Structure

```text
src/            Application source code
tests/          Automated tests
docs/           Project and technical documentation
config/         Configuration
scripts/        Development/operational scripts
deployments/    Deployment manifests and infrastructure definitions