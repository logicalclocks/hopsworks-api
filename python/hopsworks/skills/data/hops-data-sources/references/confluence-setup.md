# Confluence data source setup

A Confluence data source holds one token, encrypted in Hopsworks and never returned when the data source is read.
The sync job asks Hopsworks for the token's Authorization header when it starts, so only members who may edit the project's data sources can run it.

## Confluence Cloud

The data source takes the site URL, `https://<site>.atlassian.net`, the email address of the account the token belongs to, and the API token.

- **An account's API token**: create it at <https://id.atlassian.com/manage-profile/security/api-tokens> while signed in as that account.
  A token without scopes reads everything the account can read.
  A token with scopes reads only what its scopes allow; give it the read scopes below.
- **A service account's API token**: an organization admin creates a service account in Atlassian Administration, gives it access to the spaces to copy, and creates a scoped API token for it.
  Use the service account's email address as `--username`.

Scopes for a scoped token, all read-only: `read:space:confluence`, `read:page:confluence`, `read:blogpost:confluence`, `read:label:confluence`, `read:attachment:confluence`, `read:folder:confluence`, `read:user:confluence`, and `readonly:content.attachment:confluence` for attachment downloads.
This list is taken from Atlassian's API reference.
Without `read:user:confluence` the author columns hold account ids only, and without `read:folder:confluence` folders have no title in `ancestor_titles`.

Atlassian makes new API tokens expire within a year; a run with an expired token fails with HTTP 401, and `hops datasource info` still shows `Credentials set: True`.
Replace the token in the data source's edit form, or with `set_credentials(token)` and `update()` on the `ConfluenceConnector`; its sync jobs keep their configuration.

Hopsworks and the sync job reach the site at `https://<site>.atlassian.net` and, for scoped and service-account tokens, `https://api.atlassian.com`; attachment downloads are redirected to `https://api.media.atlassian.com`.

## Confluence Data Center

The data source takes the server URL including its context path, such as `https://wiki.example.com/confluence`, and a personal access token (Confluence 7.9 or later; profile picture, Settings, Personal Access Tokens).
There is no username.

A server whose name resolves to a private address is refused unless a Hopsworks administrator adds the host to the `confluence_private_hosts` setting.
A server with a certificate from an internal CA needs that CA in the Hopsworks truststore for the connection test and in the job's Python environment (`REQUESTS_CA_BUNDLE`) for the sync.

## What the token decides

The copy holds what the token could read in the selected spaces at the last successful run.
Page restrictions in Confluence are not carried over: every project member who can read the feature group or the attachments directory reads all of it.
Use an account or service account that can read only the spaces the project may see.
