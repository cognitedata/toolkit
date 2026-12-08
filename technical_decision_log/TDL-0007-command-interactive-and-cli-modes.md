# TDL-0007: Commands Have a CLI and an Interactive Mode

**Date:** 2026-12-08

## What

Toolkit commands are used in two different ways. Users run them by hand in a terminal, where it is helpful to be
guided through the available options. They also run in CI/CD pipelines and scripts, where no one can answer a prompt
and every option must be passed as an argument. Without a common design, each command decides on its own when to
prompt and when not to. This makes commands hard to predict and hard to script.

Some commands also modify CDF, for example by writing or deleting data. Running such a command against the wrong CDF
project can cause damage that is hard to undo.

## Decision

### Every command has a CLI mode and an interactive mode

All Toolkit commands support two modes:

- **CLI mode.** All input is given as arguments. The command never prompts, so it can run in a CI/CD pipeline.
- **Interactive mode.** The command prompts the user for the input it needs, for example which resources to select.

### A single argument selects the mode

Ideally, a single argument decides the mode. If the argument is passed, the command runs in CLI mode. If it is not
passed, the command runs in interactive mode. For example, a download command given the resources to download runs
without prompting, while without them it asks the user which resources to download.

### Commands that modify CDF require the user to confirm the CDF project

The exceptions are commands that modify CDF:

| Command           | Confirm the project | Bypass with `--cdf-project` |
|-------------------|---------------------|-----------------------------|
| `cdf deploy`      | Yes                 | Yes                         |
| `cdf data upload` | Yes                 | Yes                         |
| `cdf data purge`  | Yes                 | No                          |

These commands require the user to type in the name of the CDF project they are writing to. The command only
continues if the typed name matches the project in the user's credentials.

For `cdf deploy` and `cdf data upload`, the prompt can be bypassed by passing the project with `--cdf-project`. The
command checks that the value matches the project in the credentials. This lets the commands run in CI/CD pipelines.

For `cdf data purge`, the prompt cannot be bypassed. This is by design.

## Why

- **Predictability.** When one argument decides the mode, users know whether a command will prompt by looking at the
  arguments they pass. Scripts never hang on an unexpected prompt.
- **Usability.** Interactive mode lets users discover options without reading the documentation first. CLI mode lets
  the same command be automated.
- **Safety.** Typing the project name forces the user to stop and check which CDF project they are about to change.
  This guards against credentials that point to the wrong project, for example production instead of development.
- **Automation where it is needed.** Deploying configurations and uploading data are routine steps in CI/CD
  pipelines, so `--cdf-project` lets them run without a prompt while still checking the project.
- **No automated deletion.** Purging deletes data and cannot be undone. It is not a routine pipeline step, so we
  require a human to confirm it every time.
