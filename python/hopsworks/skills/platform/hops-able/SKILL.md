---
name: hops-able
description: Use when listing or forking Hopsable systems from the hops CLI, or signing the CLI in to Hopsable. Input a Hopsable system id; output the user's systems or a new forked system.
---

# hops able: Hopsable systems

`hops able` works on Hopsable's own objects. Every command takes `--json`.

## Address

The CLI reads the Hopsworks variable `hopsable_url`. When the variable is unset (404), the CLI uses the env `HOPSABLE_URL`. Any other failed read of the variable also falls back to `HOPSABLE_URL` when it is set. The address must be https, except plain http to `127.0.0.1`, `localhost`, `::1` or `host.docker.internal`. It may not carry a user, a path, a query or a fragment.

## Credentials

- In a Hopsable sandbox (`HOPSABLE_SANDBOX=1`), the CLI sends its Hopsworks API key. No login is needed, and `login` and `logout` refuse to run.
- On a laptop, `hops able login` opens the browser at Hopsable. After "Allow the hops CLI", the browser hands a code to the CLI on 127.0.0.1. The browser must run on the same computer as the CLI. The token is kept in `~/.hops-able.json` (mode 600) and is sent only to the Hopsable that issued it.

## Commands

```bash
hops able login                       # sign in through the browser on this computer
hops able system list                 # ID, NAME, PROJECT, STATUS, UPDATED
hops able system fork <system id>     # prints: Forked <id> into <new id>.
hops able logout                      # revokes and removes this computer's token
```

A fork works on an idle system. Each `fork` invocation sends one new fork id. The new system is named after its source with " (fork)" and shows in `system list` at once.

## Errors

| Message | Meaning |
|---|---|
| This Hopsworks has no Hopsable. | The variable is unset and `HOPSABLE_URL` is not set. |
| Cannot read hopsable_url from <host>. | The variable read failed and `HOPSABLE_URL` is not set. |
| The Hopsable address <value> is not valid. | The address breaks the rules above. |
| Cannot reach Hopsable at <origin> from here. | No connection. In a sandbox, web access may be off or held. |
| Run hops able login. | No token for this Hopsable, or Hopsable refused it. |
| A sandbox needs no login. | `login` or `logout` ran with `HOPSABLE_SANDBOX=1`. |
| This login was not started here. | The browser's callback did not match this login. The CLI keeps waiting. |
| No login arrived in 5 minutes. | Nobody allowed the login in time. Run it again. |
| Hopsable answered with a redirect | hops follows no redirect. Check the address. |

Hopsable's own refusals print as it words them: a busy system (409), a limit reached (429), Hopsable restarting (503), not allowed (403), or not found (404).
