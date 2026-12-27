# Factory definition reference

`apiVersion: hopsworks.ai/factory/v1`, `kind: Factory`.
The cluster refuses a definition that breaks a rule below, and `hops factory validate` checks the same rules offline.

## Top level

| key | required | rule |
| --- | --- | --- |
| `name` | yes | `[a-z][a-z0-9-]*`, at most 63; not a built-in's name (`ml-batch`, `ml-realtime`, `ml-streaming`, `ml-agent`, `ml-finetune`, `ml-rag`, `analytics-bronze`, `analytics-silver`, `analytics-gold`, `analytics-pipeline`, `analytics-ingestion`, `analytics-semantic`, `analytics-dashboard`, `ontology`, `custom-factory`) |
| `title` | yes | text, at most 255 |
| `description` | no | text |
| `tags` | no | the tools the system uses, which the Factory page filters its cards by: at most 8 labels of at most 32 characters |
| `languages` | no | the programming languages it is written in, filtered apart from the tools: the same limits |
| `chat` | no | text: what the requirements chat beside the form asks about and suggests, in prose; it is added to the chat's instructions and takes precedence over them |
| `requires` | no | what the factory needs of the project, a list of `platform_intelligence`: where the project cannot use Platform Intelligence for the member, as `GET /project/{id}/platformIntelligence` answers (for example, the project has no default LLM), the Factory greys the factory out with the reason and Hopsworks refuses to register a new system of it (error code `150132`); a clone keeps it |
| `form.sections` | yes | a non-empty list |
| `phases` | yes | a non-empty list |
| `build` | yes | `builtin` or `instructions` |
| `list.columns` | no | extra columns of the Factory's list |
| `presets` | no | named starting answers |

The whole definition is at most 29000 bytes of UTF-8.

## Sections

| key | rule |
| --- | --- |
| `id` | unique, `[a-z][a-z0-9_]*` |
| `title` | text |
| `collapsed` | true shows the section as a one-line summary of its answers, with Edit |

A form has no conditions: every question of a section is shown, and `when` is refused.
| `fields` | a non-empty list |

## Fields

Every field has a unique `id`, a `type` and a `label`, and may have `help`, `required`, `required_when`, `default` and `key`.
`key` is the dotted path where the answer goes in the answers the build gets (`sla.batch.cadence`); the id when absent.
`required_when: {field, equals}` makes a field required while the form's choice field `field`, in any section, is answered `equals`, one of its option values, or defaults to it when it has no answer; a field inside a list cannot have one.

| type | renders as | answer |
| --- | --- | --- |
| `slug` | text checked against `[a-z][a-z0-9-]*`, unique among the project's systems; every form has one | string |
| `text`, `textarea` | input, text area | string |
| `number` | number input; `min`, `max` | number |
| `datetime` | a date and time picker, in UTC | `YYYY-MM-DDTHH:MMZ` |
| `boolean` | checkbox | true or false |
| `choice` | one of `options`; with `default_from: browser_language`, the Hopsworks form preselects the first of the browser's languages whose primary subtag (`fr` of `fr-CA`) is an option's value, else `default`, and never replaces an answer already given; `hops factory run` offers `default` | string |
| `multichoice` | some of `options` | list of strings |
| `feature_group` | one of the project's feature groups; `filter: {layer: [bronze, silver, gold], hide_logging: true}` | `{name, version}` |
| `feature_groups` | several of them, with the same `filter` | list of `{name, version}` |
| `directories` | directories of the project, each picked in a file browser | list of project-relative paths, such as `Resources/docs` |
| `files` | files and directories of the project, picked together in a file browser, each with one of `options` as its kind; a directory reads its subdirectories unless cleared and takes `include` and `exclude` shell patterns below it; with Platform Intelligence, **Classify** guesses each kind and **Which files** turns words into patterns; not inside a list | list of `{path, kind}` for a file, with `dir: false` or no `dir`, and a directory `{path, dir: true, kind, recursive: false, include, exclude}`, `recursive` only when false |
| `semantic_project` | a new semantic project, named after the system or as typed, or one of the project's own; not inside a list | `{create: true}`, `{create: true, name}` or `{create: false, name, id}` |
| `list` | entries added and removed by the user, each asking its own `fields`; `item_label`, `min_items` | list of objects |
| `llm` | a model of the project's LLM gateway, picked from the models that serve the chat API, or the project default model; `sources`, a non-empty list of `PROJECT`, `SHARED` and `EXTERNAL`, each once, limits the models listed and picked to those sources, and the project default is offered whatever it is; the form and `hops factory run` start on the project default, the project's own or the cluster's, without one on the first model the field can pick, a running one before a stopped one, and with none configured the form links to the project's LLM Gateway settings; a model the gateway lists as unavailable is shown with its reason and cannot be picked; a model the project cannot call is refused with who can add one, and so is a project default it cannot call where the field is required: mark the field `required` when the build always calls the model, or `required_when` the choice of mode that uses it; not inside a list | `{source: DEFAULT}`, or `{source: PROJECT \| SHARED \| EXTERNAL, id}` as `ModelServing.get_llm_models()` lists it, with a source of `sources` |
| `account_env` | an input (`secret: true` hides it) saved as the user's account variable `env`; not inside a list | nothing: it never reaches the answers |
| `secrets` | rows of a name (`[A-Z][A-Z0-9_]*`, at most 63) and a hidden value, each value saved as the user's private account variable of that name; a row left without a value keeps the account's variable; not inside a list | list of the names, never the values |
| `entry` | in a change's form only: one item of the list at `from` in `system.yaml` (a dotted path; a list met on the way is walked through, so `marts.jobs` is every mart's jobs), named by its `value` key (default `slug`) and shown by `show` (default `name`); with `fill: true` the chosen item's values prefill the change's other fields, read at their keys | the item's `value` |

An option is a value, or `{value, label}` to show a label.

## Phases

`{key, label, minutes}`: `key` unique, `[a-z][a-z0-9_]*`, not `system`, `factory` or `schema_version`; `minutes` the estimate the progress bar shows while it is not done.
The build writes each phase's `status` (`pending`, `running`, `met`, `unmet`), `started` and `finished` to the block of `system.yaml` named by its key.

## Build

- `instructions`: what the system's agent (Claude Code or GitHub Copilot) does, in prose. It runs as `/hops-factory-<name> <slug>` in the system's directory, wrapped in the rules every factory shares: resume from `system.yaml`, record phases, record `outputs`, keep the code in a `hops-<slug>` GitHub repository.
- `skills`: skills to load before the instructions.
- `answers`: constants every system gets in `requirements`. `system_type` also places a project's factory in the Factory page's New menu: `analytics`, `pipeline`, `ingestion`, `ontology` or `dashboard` (or a `builtin` starting with `analytics`) lists it under Analytics, anything else under ML System.
- `builtin: mlsystem | analytics-bronze | analytics-silver | analytics-gold`: build with that built-in instead. `answers` are constants every system gets (`{system_type: batch}`); the answers that built-in reads go to it, the others to `requirements.extra`, and `instructions` to `factory.instructions`, which the built-in build follows too.

## List columns

`{label, from}`: `from` is a dotted path into the system's `system.yaml`, such as `requirements.cadence`.

## What a system gets

`hops factory run <name>` takes the answers from `--answers` (a JSON file nested by each field's key, as the UI writes it) or asks each question in the terminal, then writes `<slug>/system.yaml` with `factory: {name, version, phases}`, `system`, `requirements` (the answers shown) and a `pending` block per phase; `<slug>/.claude/commands/hops-factory-<name>.md`; and `<slug>/AGENTS.md`; then registers the system with the factory and the definition version it was built with.
Editing a factory saves a new version; a system keeps the version it was built with.
`hops factory run <name> <slug>` resumes the system from its `system.yaml`, which records the factory, its version and the answers, so it takes no answers file.

## Presets

`presets: [{id, label, description, tags, languages, answers, fixed}]`: `answers` are starting answers by field id, `fixed` answers sent as they are and never shown (the built-in ML factories' examples set `example` there).
The Factory lists each as a blueprint card, with its own `tags` and `languages` or else the factory's; `hops factory run <name> --preset <id>` starts from one.

## Changes

`changes: [{id, label, description, form, instructions}]`: what can be asked of a system after it is built, each with its own form (the same field types, no slug field needed, `entry` fields allowed) and the `instructions` the build follows.
`hops factory run <name> <slug> --change <id>` takes the answers from `--answers` or asks them, checks them against the form and `system.yaml`, appends `{id, label, at, answers, instructions, status: pending}` to the system's `changes` in `system.yaml`, and resumes the build, which carries out each pending request first and marks it `done` or `failed`.
The Factory lists a system's changes under **Change** on its page. They are the factory's current version's, also for a system built with an earlier one.
A change that deletes part of a system says so in its instructions, and the build deletes only with `hops factory system delete-assets <system>`, which refuses a feature group the system reads or one of a lower analytics layer.

```yaml
changes:
  - id: drop-week
    label: Drop a week
    instructions: Remove the week in answers.week from requirements.weeks and rebuild the dashboard without it.
    form:
      sections:
        - id: pick
          title: Week
          fields:
            - {id: week, type: entry, label: Week, from: outputs.weeks, value: name}
```
