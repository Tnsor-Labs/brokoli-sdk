# Troubleshooting

This guide covers common problems when building pipelines with the Brokoli Python SDK. Start with the [README](../README.md) if you have not installed the SDK yet.

## The package does not import

- Confirm that you installed the SDK into the same Python environment that runs your script.
- Check your Python version against `requires-python` in `pyproject.toml`, which is Python 3.9 or later.
- Reinstall in a clean virtual environment to rule out a conflict with another package.

## A pipeline does not run as expected

1. Compile the pipeline to YAML first and check the output before deploying it.
2. Run the smallest example from the `examples` directory. If that works, add your own steps back one at a time.
3. Check the first error in the output, not only the final summary.
4. Confirm that every connection and credential the pipeline uses is reachable from the machine running the code.

## Authentication or connection errors

- Verify that the credentials are current and have not expired or been rotated.
- Use `${ENV_VAR}` placeholders in the YAML and let the runtime interpolate them, rather than putting literal secrets in pipeline code.
- Check host, port and database names for typing errors.
- Test the connection outside the SDK, for example with the database client, to tell whether the problem is in the network, the credentials or the SDK.
- Never paste real credentials, tokens or connection strings into an issue or a log file.

## Type checking or lint failures in a contribution

This project uses mypy in strict mode and ruff. Run the checks described in [CONTRIBUTING.md](../CONTRIBUTING.md) locally and fix the first reported error before re-running, since later errors are often caused by the first one.

## Still stuck?

Search the existing issues first. If nothing matches, open a new issue with the SDK version from `brokoli --version`, the Brokoli server version, your Python version, your operating system, a small example that reproduces the problem and the full error, with secrets removed.
