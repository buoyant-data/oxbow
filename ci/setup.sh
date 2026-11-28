#!/usr/bin/env bash

if [ -f "${HOME}/.cargo/env" ]; then
        . "${HOME}/.cargo/env"
fi;

# Prefer virtualenv when it is installed, otherwise use the stdlib venv module
# (hosted runners such as GitHub Actions do not ship the virtualenv command)
if command -v virtualenv >/dev/null 2>&1; then
        virtualenv venv
else
        python3 -m venv venv
fi;

source venv/bin/activate

# cargo-lambda comes from the PyPI wheel rather than `cargo install`, which
# compiles from source and is rate limited by the crate mirror on agents.
if ! command -v cargo-lambda >/dev/null 2>&1; then
        pip install cargo-lambda
fi;

pip install ziglang
pip install boto3 pytest
