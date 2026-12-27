# Frequently asked questions

## What is the Brokoli SDK for?

It is a Python SDK for building data pipelines in code. You define sources, transforms and sinks, then run the pipeline locally or deploy the same definitions to the Brokoli platform.

## Which Python versions are supported?

Use Python 3.11 or newer, as stated in the README. If installation fails, check the active Python version in the environment where you ran the install command.

## Do I need a Brokoli account to try the SDK?

No. You can install the package and run examples locally without an account. Account credentials are only needed for features that talk to the hosted Brokoli service.

## How do I keep credentials out of my pipeline code?

Read secrets from environment variables or your deployment secret store, and pass them into source or sink configuration at runtime. Do not commit API keys, passwords or connection strings to your repository.

## Can I test a pipeline without writing to a real destination?

Yes. Point the sink at a local file, a test table or another disposable destination, and use a small sample of input data. Check row counts and a few output records before running against production data.

## Where should I look when a pipeline fails?

Start with the first error in the run output, then check the source connection, transform input types and sink permissions in that order. Note the SDK version, Python version and the step that failed when you ask for help.

## How do I report a bug or ask a question?

Search existing issues first. If you open a new issue, include a minimal pipeline example, the expected behaviour, the actual behaviour and the full error message with secrets removed.
