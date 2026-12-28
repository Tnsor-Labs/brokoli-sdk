# Frequently asked questions

## What is the Brokoli SDK for?

It is the authoring library for Brokoli, the open-source ETL/ELT platform. You write pipelines in Python with `Pipeline`, as in the Quick Start of the README, and they compile to the same YAML the platform runs, so you can use YAML directly if you prefer. The SDK describes and deploys a pipeline, and a Brokoli server runs it.

## Which Python versions are supported?

Use Python 3.9 or later, as declared by `requires-python` in `pyproject.toml`. If installation fails, check the active Python version in the environment where you ran the install command.

## Do I need a Brokoli account to try the SDK?

No. There is a hosted service, Brokoli Cloud, next to the server that anybody can run. Nobody needs an account to try the SDK, but a server is needed to run a pipeline. Without one, `brokoli compile my_pipeline.py --check` checks a pipeline, and a `@task` function can be tested with pytest.

## How do I keep credentials out of my pipeline code?

Do not use `${ENV_VAR}` placeholders, because there is no such placeholder and the text would be left as it is, so the server would use it as the password. A password belongs in a connection on the server, named with `conn_id`. Other secrets go into a variable of type secret, written as `${var.api_key}`. The README shows both under "Connections and variables". Do not commit API keys, passwords or connection strings to your repository.

## Can I test a pipeline without writing to a real destination?

Yes. Point the sink at a test table or a local file, and use a small input. `brokoli validate` checks a pipeline against a server and runs nothing.

## Where should I look when a pipeline fails?

`brokoli status` and `brokoli logs` show it from the command line. Note the SDK version, Python version and the step that failed when you ask for help.

## How do I report a bug or ask a question?

Search existing issues first. If you open a new issue, include a minimal pipeline example, the expected behaviour, the actual behaviour and the full error message with secrets removed.
