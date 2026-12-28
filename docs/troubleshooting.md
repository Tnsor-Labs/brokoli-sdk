# Troubleshooting

This guide covers common problems when building pipelines with the Brokoli Python SDK. Start with the [README](../README.md) if you have not installed the SDK yet.

## The package does not import

- Confirm that you installed the SDK into the same Python environment that runs your script.
- Check your Python version against `requires-python` in `pyproject.toml`, which is Python 3.9 or later.
- Reinstall in a clean virtual environment to rule out a conflict with another package.

## A pipeline does not run as expected

1. Run `brokoli compile my_pipeline.py --check` first. It needs no server.
2. Run the smallest example from the `examples` directory. If that works, add your own steps back one at a time.
3. Check the first error in the output, not only the final summary.
4. A connection is reached from the Brokoli server, not from the machine running the code. If the server cannot reach it, check the connection in the web UI with **Test connection**.

## Authentication or connection errors

- Verify that the credentials are current and have not expired or been rotated.
- Keep passwords in a connection on the server, named with `conn_id`, and other secrets in a variable of type secret, written as `${var.api_key}`, rather than putting literal secrets in pipeline code. There is no `${ENV_VAR}` placeholder, so such a text would be left as it is.
- Check host, port and database names for typing errors.
- Use **Test connection** in the web UI to tell whether the problem is in the network, the credentials or the SDK.
- Never paste real credentials, tokens or connection strings into an issue or a log file.

## Type checking or lint failures in a contribution

This project uses mypy in strict mode and ruff. Run the checks described in [CONTRIBUTING.md](../CONTRIBUTING.md) locally and fix the first reported error before re-running, since later errors are often caused by the first one.

## Still stuck?

Search the existing issues first. If nothing matches, open a new issue with the SDK version from `brokoli --version`, your Python version, the smallest pipeline that shows the problem, and the full error output. Remove credentials and private data before sharing.
