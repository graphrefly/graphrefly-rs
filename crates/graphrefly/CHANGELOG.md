# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.0.3](https://github.com/graphrefly/graphrefly-rs/compare/graphrefly-rs-v0.0.2...graphrefly-rs-v0.0.3) - 2026-12-15

### Fixed

- *(rs)* a host's recipe that builds the whole list takes the request a restore has built
- *(rs)* a collection's request is restored in its own turn, and a pausable's recipe holds no null
- *(rs)* a host's recipe finds a collection's nodes in a restore, beside the public recipes
- *(rs)* what a WebSocket connection still has to do stops at a start or a close made in its notices
- *(rs)* a WebSocket connection's callbacks, sends and queue act only for that connection
- *(rs)* a WebSocket session is open once it holds its handle, and a late answer does not stand for a send's cancel
- *(rs)* a collection's nodes are restored each in its turn, again after a restore and under an empty name; a deep chain on an explicit stack
- a pausable is known by its definition's function, and pause has its own recipe
- *(rs)* pausable_of goes by the node's function
- *(checkpoint)* a restart owner whose inner is a state is not restored
- *(combinators)* concat_of is refused when it is built over a node that is not its first source
- *(checkpoint)* a holder's demand and a restart owner's restart node restore only as a state
- *(checkpoint)* a collection's snapshot over other dependencies gives the shared refusal reason (R-checkpoint@4)

### Other

- *(operator traces)* the report at root a25eb1a: 704 pass, 7 not run, 0 fail
- *(operator traces)* the report at root a25eb1a: 704 pass, 7 not run, 0 fail
- *(operator traces)* the report at root a25eb1a: 704 pass, 7 not run, 0 fail
- *(operator traces)* the report at root a25eb1a: 704 pass, 7 not run, 0 fail
- *(rs)* the queue a WebSocket close takes, as clippy wants it
- *(operator traces)* the report at root a25eb1a: 704 pass, 7 not run, 0 fail
- *(operator traces)* the report at root a25eb1a: 704 pass, 7 not run, 0 fail
- *(operator traces)* the report at root a25eb1a: 704 pass, 7 not run, 0 fail
- *(rs)* every build function, captured, restored and captured again, cold and live (R-checkpoint@6)
- *(operator traces)* the report at root a25eb1a: 704 pass, 7 not run, 0 fail
- *(operator traces)* pin the root at a25eb1a
- *(operator traces)* the report at root 57d75f4: 704 pass, 7 not run, 0 fail
- *(operator traces)* pin the root at 57d75f4
- *(operator traces)* the report at root 257d61a: 704 pass, 7 not run, 0 fail
- *(operator traces)* pin the root at 257d61a
- *(operator traces)* the report at root 151950b: 704 pass, 7 not run, 0 fail
- *(operator traces)* pin the root at 151950b
- *(operator traces)* the report at root 1c9027e: 704 pass, 7 not run, 0 fail
- *(operator traces)* pin the root at 1c9027e
- *(demand)* the holder's restore descriptor cites R-checkpoint@4
- *(operator traces)* the report at root eef1571: 704 pass, 7 not run, 0 fail
- *(operator traces)* pin root eef1571, the round's final root commit (B166, B167; no trace changed)
- *(demand)* a holder's service recipe takes the holder's two dependencies (graphrefly-rs:D37)
# Changelog
