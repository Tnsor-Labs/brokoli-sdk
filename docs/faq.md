# Frequently asked questions

## What is the Brokoli SDK for?

It is the authoring library for Brokoli, the open-source ETL/ELT platform. You write pipelines in Python with `PipelineDefinition`, and they compile to the same YAML the platform runs, so you can use YAML directly if you prefer.

## Which Python versions are supported?

Use Python 3.11 or newer, as declared by `requires-python` in `pyproject.toml`. If installation fails, check the active Python version in the environment where you ran the install command.

## Do I need a Brokoli account to try the SDK?

No. Brokoli is self-hosted and there is no hosted service, so you can install the package and run examples locally without an account.

## How do I keep credentials out of my pipeline code?

Use `${ENV_VAR}` placeholders in the YAML and let the runtime interpolate them. Do not commit API keys, passwords or connection strings to your repository.

## Can I test a pipeline without writing to a real destination?

Yes. Use the platform's pipeline validate, dry-run and preview commands with sample data before running against production data.

## Where should I look when a pipeline fails?

Start with the logs, per-node run stats and error messages, then check the step that failed. Note the SDK version, Python version and the step that failed when you ask for help.

## How do I report a bug or ask a question?

Search existing issues first. If you open a new issue, include a minimal pipeline example, the expected behaviour, the actual behaviour and the full error message with secrets removed.
