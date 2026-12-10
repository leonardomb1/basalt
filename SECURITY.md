# Security

## Reporting a vulnerability

Report it privately, never in a public issue:

- through GitHub's **Report a vulnerability** button on the repository's
  [Security tab](https://github.com/leonardomb1/basalt/security), or
- by email to **lmbaudin2013@gmail.com**, with `basalt security` in the subject.

Say what is affected (the version from `basalt --version`, the connector or file
format), how to reproduce it, and what an attacker gains. basalt has one
maintainer: expect an answer within a week. A confirmed issue is fixed in a new
release, published with an advisory that credits you unless you ask otherwise;
please keep it private until that release is out.

## Supported versions

basalt is `0.y.z`: only the latest release gets fixes. Upgrading is replacing one
binary.

## What counts

A vulnerability is a way for data basalt reads, or a server it talks to, to make it
do what its user did not ask. For example:

- a file (CSV, Parquet, Delta, Avro, Arrow, Excel, XML, JSON, a zip or gzip
  stream) that crashes basalt, reads or writes memory it should not, or makes it
  touch a path outside the one named;
- a server, or someone between basalt and one, that gets past TLS or SSH
  verification, or is sent a credential meant for another host;
- a credential (a password, a key, a token, a SAS) written to a log, an error
  message, `EXPLAIN` output or a file it was not meant for.

A script is a program. Running a script from someone you do not trust is running
their code: it can read and write files and connect wherever its user can, so that
is not a vulnerability in basalt.

## Verifying a release

Every release asset has a `.sha256` beside it, and a build provenance attestation
that it was built by this repository's release workflow from the tagged commit:

```console
sha256sum -c basalt-x86_64-linux.sha256
gh attestation verify basalt-x86_64-linux --repo leonardomb1/basalt
```
