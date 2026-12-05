# Agent instructions

## Flaky tests

A test that fails only sometimes means something is fundamentally wrong, in the code or in the test. Never rerun it until it passes, mark it ignored, or call it unrelated. Stop, diagnose the cause, and fix it before doing anything else.

## Threat model

Assume there are no adversarial actors: clients, servers, storage endpoints, and the network are honest (though buggy, slow, or crash-prone). Do not add security hardening, HTTP/XML smuggling defenses, wire bit-corruption tampering, or tests that assume malicious actors. Guards for accidental client mistakes and producer determinism (such as the SQLite authorizer, transaction frame recovery, JS state isolation/resource limits, and oversized-effect aborts) are fine.
