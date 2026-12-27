---
name: hops-factory
description: Use when creating, editing, cloning, importing, exporting or deleting a software factory in Hopsworks (the built-in ML system, LLM fine-tuning, analytics and ontology factories, or a project's own), or writing a factory definition YAML. Auto-invoke on "factory", "new factory", "factory definition", "hops factory". Input what the factory should build; output a validated definition imported into the project.
---

# Hopsworks software factories

A factory is a YAML definition: the questions of a creation form, the phases of the build, and the instructions Claude Code follows to build what the answers describe.
The Hopsworks UI generates the form, the Factory page section and the progress bar from it.
Fifteen factories are built in and read-only: `ml-batch`, `ml-realtime`, `ml-streaming` (batch features in dbt on Trino and streaming features in Spark Structured Streaming) and `ml-agent` (ML systems), `ml-finetune` (LoRA or QLoRA fine-tuning of a foundation model on GPUs in a Python or Ray job, evaluated against the base model and served with vLLM, built from its written instructions), `ml-rag` (documents in chosen directories chunked and embedded into a feature group with a vector index, k chosen from a retrieval evaluation, and answered by an LLM through an agent deployment and an app or one Python app, built from its written instructions), `analytics-bronze`, `analytics-silver`, `analytics-gold` and `analytics-semantic` (analytics layers), `analytics-pipeline` (a data pipeline in PySpark, DuckDB, Polars or dbt on Trino, built from its written instructions, whose system.yaml has only the `features` block), `analytics-ingestion` (dlt ingestion of data sources into feature groups, built from its written instructions, whose system.yaml has only the `ingestion` block), `analytics-dashboard` (a dashboard settled in the requirements chat from what it should capture and the data that feeds it: a code-first Python app with a JavaScript UI and an Ask box whose agent answers questions about the selected panels with the project's LLM, or a free-form Superset dashboard; built from its written instructions, see hops-dashboard), `ontology` (an auto-generated ontology and chat over feature groups, SQL data sources and documents, as a Python app, jobs, a read-only relate graph, a vectors store and a generated semantic project the chat queries, with LLMs on the LLM gateway and the embedding model on CPU in the app by default, or vLLM deployments; see hops-ontology), and `custom-factory` (designs a project factory of your own in the requirements chat: purpose, data, steps, functional and non-functional requirements each with the test, evaluation or benchmark that checks it, and consumption; its build writes, validates and imports the definition, and the new factory's verify phase runs those checks on every system it builds); `analytics-bronze` builds only its examples, generated data from a generator in the hops-analytics references.
A project's data owners add its own: designed with the Factory's coding agent through `custom-factory`, written from scratch, cloned from any factory, or imported from a YAML file.

## Contract
- **Input:** what the factory should build and what to ask the user.
- **Output:** a definition that passes `hops factory validate`, imported with `hops factory import`.
- **Pre-condition:** the caller is a data owner of the project to create, edit or delete one.

## Commands
```bash
hops factory list                                  # built-in and project factories, version, systems
hops factory get <name> [--version N]              # the definition
hops factory export <name> [-o file.yaml]
hops factory validate file.yaml                    # offline check, no cluster needed
hops factory import file.yaml [--name new] [--yes] # create; --update saves a new version
hops factory clone <source> <new-name> [--title T]
hops factory enable|disable <name>
hops factory delete <name>                         # refused while systems built with it exist
hops factory run <name> [--answers answers.json] [--preset id] [--no-launch]
                                                   # a new system; without --answers the questions are asked here
hops factory run <name> <slug>                     # resume a system from its <slug>/system.yaml, no answers needed
hops factory system list [--factory <name>]        # the systems built, with the factory and version of each
hops factory system status|register|remove|delete <system>
hops factory run <name> <slug> --change <id> [--answers F]  # request one of the factory's changes; the build carries it out
hops factory system dir <slug>                     # the system's directory
hops factory system delete-assets <system> --job J --table T:V  # what a build deletes with; refuses what the system reads, what another system names, and what is not this system's
```

## Writing a definition
Start from the smallest one that works and grow it; validate after every change.
```yaml
apiVersion: hopsworks.ai/factory/v1
kind: Factory
name: churn-review            # lowercase, digits, hyphens; the CLI name
title: Churn review
description: A weekly review of churn drivers, as a Superset dashboard.
form:
  sections:
    - id: basics
      title: Basics
      fields:
        - {id: name, type: slug, label: Name, required: true}
        - {id: question, type: textarea, label: "What should it answer?", required: true}
    - id: refresh
      title: Refresh
      collapsed: true          # a one-line summary of its answers, with Edit
      fields:
        - {id: cadence, key: refresh.cadence, type: choice, label: Cadence, default: weekly,
           options: [{value: daily, label: Every day}, weekly]}
        - id: tables
          type: list
          label: Tables to read
          item_label: Table
          fields:
            - {id: table, type: feature_group, label: Feature group, required: true, filter: {layer: [silver]}}
phases:
  - {key: build, label: Build, minutes: 20}
  - {key: verify, label: Verify, minutes: 5}
build:
  skills: [hops-superset]
  instructions: |
    Read requirements in system.yaml and build a dashboard that answers requirements.question.
```
- Every form needs a `slug` field: it names the system's directory.
- Quote a label holding `?`, `:` or `#`: it is YAML.
- A form has no conditions: every question of a section is shown. Put optional questions in a `collapsed: true` section, which shows a summary of its answers with Edit.
- `key` puts an answer at a dotted path of the answers the build gets; the id when absent.
- An LLM the system calls is an `llm` field: a model of the project's LLM gateway, which a workload calls with its own serving key, so no provider key is asked for. Never ask for an LLM endpoint or key with `account_env` fields.
  An `llm` field left at the project default is checked only where it is required: make it `required` when the build always calls the model, or give it `required_when: {field: <choice field>, equals: <value>}` when a choice of mode decides; `sources` limits the models it offers when the build cannot call a `SHARED` one.
- `account_env` fields (`env: HF_TOKEN`, `secret: true`) are saved as the user's account variables, never in `system.yaml`.
- `secrets` fields ask for rows of a variable name and a hidden value; each value is saved as a private account variable, and only the names reach `system.yaml`.
- A credential the answers lack is asked for in the chat with a `hops-secret` block, never in a message or with AskUserQuestion or `ask_user` (see `hops-data-sources`): the chat saves it as a private account variable and you get its name.
- `presets` are named starting answers, each a blueprint card on the Factory page: `{id, label, answers: {<field id>: ...}, fixed: {...}}`.
- `tags` (tools, such as `[Spark, dbt]`) and `languages` (such as `[Python, SQL]`) are what the Factory page filters its cards by, on the factory and optionally on a preset: at most 8 short labels each.
- A phase key cannot be `system`, `factory` or `schema_version`.
- To extend a built-in instead of replacing it, clone it: the clone keeps `build.builtin` (`mlsystem`, `analytics-bronze`, `analytics-silver` or `analytics-gold`) and its questions; answers the built-in build does not read land in `requirements.extra` and the clone's instructions in `factory.instructions` of each system's `system.yaml`.

Field types, list columns and every rule: [references/definition.md](references/definition.md).

## Rules
- Validate before importing; fix every problem `hops factory validate` prints.
- Never put a secret, a token or a shell command meant to run unreviewed into a definition: the instructions run in the Terminal of whoever builds with it.
- Importing someone else's definition: read its `build.instructions` in full first, as `hops factory import` prints them.
- A factory with systems cannot be deleted; delete its systems first with `hops factory system delete <system> --assets`.

## Next steps
- [hops-job](../hops-job/SKILL.md) — the jobs a factory's build creates and schedules.
- [hops-ui-navigation](../hops-ui-navigation/SKILL.md) — the Factory page and Manage factories.
- [hops-ontology](../../data/hops-ontology/SKILL.md) — what the `ontology` factory builds, and how to ask its systems questions.
