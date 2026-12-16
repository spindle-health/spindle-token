# Changelog

All notable changes to `spindle-token` will be documented in this file.

## 3.0.1

### Package metadata

- The package author is now listed as Spindle Health.
- Updated the list of individual contributors in the README, which is also
  the project description on PyPI.

## 3.0.0

The library's major version now matches the newest OPPRL protocol version it
implements, v3. Existing v0-v2 code keeps working without changes.

### Post-Quantum Cryptography

- Added OPPRL v3 (`OpprlV3`, tokens `opprl_token_1v3` through
  `opprl_token_13v3`). v3 replaces RSA-OAEP transcryption with ML-KEM
  (FIPS 203) key encapsulation plus AES-256-GCM, so ephemeral tokens in transit
  resist "harvest now, decrypt later" attacks by future quantum computers.
  v3 uses ML-KEM-1024 and HKDF-SHA384, aligning with the NSA's CNSA 2.0
  parameter choices.
  v3 tokens use raw ML-KEM keys and cannot be mixed with v0-v2 tokens in one
  operation. v0, v1 and v2 are unchanged.
- Added `generate_keys(algorithm="ml-kem" | "rsa")`, which defaults to ML-KEM,
  and `generate_mlkem_keys()`.
- Added the `spindle-token keygen` CLI command, which defaults to ML-KEM keys.
- Added `get_opprl_v3_tokens()` and `get_opprl_v3_token_by_name()` to the
  Spark-free `spindle_token.opprl.metadata` module.
- `PROTOCOL.md` is now version 1.1 and specifies OPPRL v3.

### Documentation

- The getting-started guide, CLI docs and Databricks notebooks now use OPPRL v3
  and ML-KEM keys.
- Added a guide to migrating from OPPRL v2 to v3. v3 tokens do not match v2
  tokens, so existing datasets must be re-tokenized from PII to link with v3
  data.

## 2.4.2

### Security and Compatibility

- Raised the minimum `cryptography` version to 50.0.0, which fixes
  CVE-2026-69247 by preventing distinguishable errors or timing during PKCS7
  encrypted-key unwrap from acting as a Bleichenbacher oracle.
- Adopted the upstream deprecation of finite-field Diffie-Hellman key exchange.
  `spindle-token` does not use the deprecated FFDH APIs.

## 2.4.1

### Security and Compatibility

- Raised the minimum `cryptography` version to 49.0.0, excluding affected
  releases that could incorrectly accept a wildcard DNS subject alternative
  name outside an intermediate CA's permitted name constraint. The previous
  lock already selected 46.0.6, which contained the upstream verifier fix, but
  the published dependency range still allowed vulnerable 46.0.5.
- Moved the lock beyond 46.0.6 to include the fix for CVE-2026-39892, where
  passing non-contiguous Python buffers to supported APIs could cause a buffer
  overflow.
- Official `cryptography` wheels now use OpenSSL 4.0.1, including the OpenSSL
  security updates first shipped in `cryptography` 48.0.1.
  Source-distribution builds remain responsible for their linked OpenSSL
  version.
- Adopted the upstream 49.0.0 platform support boundary: `cryptography` no
  longer publishes macOS x86-64 or 32-bit Windows wheels.

## 2.4.0

### API

- Added `transcrypt_out()` and `transcrypt_in()` as the preferred names for
  preparing tokenized datasets for sharing and restoring received ephemeral
  tokens.
- Deprecated `transcode_out()` and `transcode_in()`; they remain available as
  compatibility aliases and emit `DeprecationWarning`.
- Added `spindle-token transcrypt` as the preferred CLI command while keeping
  `spindle-token transcode` as a deprecated compatibility command.

## 2.3.0

### Packaging and Metadata

- Added Spark-free OPPRL v2 token metadata so downstream apps can inspect
  supported token names and attribute IDs without installing the Spark optional
  dependency.
- Kept OPPRL v2 runtime token definitions backed by the same ordered metadata
  used by the new metadata API.

## 2.2.0

### Performance

- Improved Spark UDF crypto performance by reusing AES-GCM-SIV and RSA key objects
  within each deserialized UDF callable instead of rebuilding them for every row.
- In local Spark benchmarks, `transcode_in()` improved dramatically.

## 2.1.0

### Packaging and Architecture

- Split the library into a base install and an optional `spark` extra so the
  core package can be used without owning PySpark in the environment.
- Made the top-level package import-safe without Spark by lazily loading Spark
  integration only when Spark-backed APIs are called.
- Kept the public root API stable, including `TokenProtocol`, while moving the
  Spark-backed implementation behind a cleaner module boundary.
- Updated Databricks notebook and CLI documentation to direct Spark users to
  `spindle-token[spark]`.

### Bug Fixes

- Fixed `tokenize()`, `transcode_out()`, and `transcode_in()` so they no longer
  silently fail when `tokens` is passed as a generator or one-shot iterator.
- Fixed the CLI import path so `import spindle_token._cli` no longer requires
  Spark at module import time.

## 2.0.0

### Security and Compatibility

- Stabilized v2 token derivation across equivalent PEM encodings.
- Added tests to ensure v2 rejects non-RSA private keys.
- Fixed an SSN normalization bug.
- Updated dependency security upgrades.
- Preserved V0 and V1 token outputs while making token assembly Spark 4-safe for mixed
  string/date inputs.
- Verified the Spark 4.0.2 Databricks notebook path with string `birth_date` inputs.
- Widened the `pyspark` install metadata to allow Spark 3.5.x through 4.1.x
  environments.
- Verified the Spark 4.1 Databricks notebook and local test path after widening
  the supported Spark range.

### Documentation

- Added a note in the getting-started guide explaining that `oci` and
  `pyOpenSSL` warnings are typically transitive environment noise rather than
  direct runtime dependencies of `spindle-token`.
- Updated the getting-started guide to reflect the tested Spark 3.5.x through
  4.1.x matrix.
- Updated the Echelon security statement in the README.
- Refreshed links after the repository rename.
- Added the `CNAME` file for the documentation site.

## 1.0.0 - 2025-10-30

- First `spindle-token` 1.0 release.
- Added a clearer error message when a required attribute is missing.
