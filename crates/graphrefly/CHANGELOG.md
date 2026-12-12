# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.0.3](https://github.com/graphrefly/graphrefly-rs/compare/graphrefly-rs-v0.0.2...graphrefly-rs-v0.0.3) - 2026-12-12

### Fixed

- *(combinators)* concat_of is refused when it is built over a node that is not its first source
- *(checkpoint)* a holder's demand and a restart owner's restart node restore only as a state
- *(checkpoint)* a collection's snapshot over other dependencies gives the shared refusal reason (R-checkpoint@4)

### Other

- *(operator traces)* the report at root 151950b: 704 pass, 7 not run, 0 fail
- *(operator traces)* pin the root at 151950b
- *(operator traces)* the report at root 1c9027e: 704 pass, 7 not run, 0 fail
- *(operator traces)* pin the root at 1c9027e
- *(demand)* the holder's restore descriptor cites R-checkpoint@4
- *(operator traces)* the report at root eef1571: 704 pass, 7 not run, 0 fail
- *(operator traces)* pin root eef1571, the round's final root commit (B166, B167; no trace changed)
- *(demand)* a holder's service recipe takes the holder's two dependencies (graphrefly-rs:D37)
# Changelog
