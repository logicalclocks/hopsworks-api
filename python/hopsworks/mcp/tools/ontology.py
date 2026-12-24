#
#   Copyright 2026 Hopsworks AB
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.
#
"""Tools that ask an `ontology` factory system about its data.

The surface follows the one the auto-ontology MCP server (Apache-2.0) publishes: the business glossary and table reads, a cheap coverage check, a question answered through the system's semantic project and a readiness verdict, with the metrics of the semantic project where that server had SQL attributes, and the documents a system reads with what they state; no tool changes a document or decides a statement.
Every tool names the system by its slug, which is also its app's name, and reaches the app through the Hopsworks app proxy as the logged-in member, so the member's project role decides what the app allows; `list_system_metrics` reads the semantic layer as that member.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

from fastmcp import (
    Context,  # noqa: TC002
)
from fastmcp.exceptions import ToolError
from hopsworks.mcp.models.ontology import OntologyAnswer, OntologyReadiness
from hopsworks.mcp.utils.sdk import run_sdk
from hopsworks.mcp.utils.tags import TAGS
from hopsworks_common.client.exceptions import RestAPIError, SemanticLayerException
from hopsworks_common.core import ontology_api


if TYPE_CHECKING:
    from fastmcp import FastMCP


def _refused(exc: RestAPIError, system: str) -> ToolError:
    return ToolError(ontology_api._refusal(exc, system) or str(exc))


async def _call(system: str, fn: Any, *args: Any) -> Any:
    try:
        return await run_sdk(fn, system, *args)
    except RestAPIError as exc:
        raise _refused(exc, system) from exc


class OntologyTools:
    """Tools for the ontology systems of the current project."""

    def __init__(self, mcp: FastMCP):
        """Register the tools with the MCP server.

        Parameters:
            mcp: The MCP server instance.
        """
        self.mcp = mcp
        for tool in (
            self.search_terms,
            self.get_term,
            self.get_term_columns,
            self.get_term_metrics,
            self.list_system_metrics,
            self.describe_table,
            self.check_answerable,
            self.ask_question,
            self.check_readiness,
            self.list_documents,
            self.list_document_items,
        ):
            self.mcp.tool(tags=[TAGS.ONTOLOGY, TAGS.READ, TAGS.STATEFUL])(tool)

    async def search_terms(
        self,
        system: str,
        query: str | None = None,
        skip: int | None = None,
        limit: int | None = None,
    ) -> Any:
        """Search the business glossary of an ontology system.

        Terms are the business concepts compiled over the system's feature groups, such as Customer, Open Order or Net Revenue, each mapped to columns and to the metrics of the system's semantic project.
        Use this first to learn what a business word means in this system before asking a question that depends on it.

        Parameters:
            system: The ontology system's slug, also its app's name.
            query: A case-insensitive substring of the term name.
            skip: Rows to skip before the page starts.
            limit: Page size, at most 100; every match when omitted.

        Returns:
            The matching terms.
        """
        return await _call(
            system,
            ontology_api._get,
            "api/terms",
            {"query": query, "skip": skip, "limit": limit},
        )

    async def get_term(self, system: str, term_id: str) -> Any:
        """Fetch one glossary term: its description, synonyms and related terms.

        Use it after search_terms to confirm a term means what you assumed.

        Parameters:
            system: The ontology system's slug, also its app's name.
            term_id: The term's id, from search_terms.

        Returns:
            The term.
        """
        return await _call(
            system, ontology_api._get, f"api/terms/{quote(term_id, safe='')}"
        )

    async def get_term_columns(
        self,
        system: str,
        term_id: str,
        skip: int | None = None,
        limit: int | None = None,
    ) -> Any:
        """List the table columns a glossary term maps to: the way from a business concept to the data behind it.

        Parameters:
            system: The ontology system's slug, also its app's name.
            term_id: The term's id, from search_terms.
            skip: Rows to skip before the page starts.
            limit: Page size, at most 100; every row when omitted.

        Returns:
            The term's column attributes.
        """
        return await _call(
            system,
            ontology_api._get,
            f"api/terms/{quote(term_id, safe='')}/column-attributes",
            {"skip": skip, "limit": limit},
        )

    async def get_term_metrics(self, system: str, term_id: str) -> Any:
        """List the metrics of the system's semantic project that read a glossary term's tables, and the fields over their columns.

        Prefer one of these metrics to writing the arithmetic yourself; the fields, such as `orders.status`, are what a question can group and filter its metrics by.

        Parameters:
            system: The ontology system's slug, also its app's name.
            term_id: The term's id, from search_terms.

        Returns:
            `metrics`, each with its name, label, description, type and origin (generated, drafted or authored), and `dimensions`, each with its column, table and the `<dataset>.<field>` a statement names it by.
        """
        return await _call(system, ontology_api._term_metrics, term_id)

    async def list_system_metrics(self, system: str) -> Any:
        """List every metric the system's semantic project serves, read from the Hopsworks semantic layer.

        The semantic project is the one the system's compile job generates, with the metrics members drafted or wrote; query it by name with the semantic layer tools.

        Parameters:
            system: The ontology system's slug, also its app's name.

        Returns:
            The semantic project's name, the build it serves and its metrics, each with its name (`<table>.<field>`), table, field, label, description, data type, expression and tags; read one with `SELECT AGG(<field>) FROM <table>`.
        """
        try:
            return await run_sdk(ontology_api._metrics, system)
        except (RestAPIError, SemanticLayerException, RuntimeError) as exc:
            raise ToolError(f"{system}: {exc}") from exc

    async def describe_table(
        self,
        system: str,
        table_id: str,
        skip: int | None = None,
        limit: int | None = None,
    ) -> Any:
        """Describe one table, a feature group of the system, through the glossary terms that reference it and their columns.

        Parameters:
            system: The ontology system's slug, also its app's name.
            table_id: The table's id, from a term's columns.
            skip: Rows to skip before the page starts.
            limit: Page size, at most 100; every row when omitted.

        Returns:
            The table's details.
        """
        return await _call(
            system,
            ontology_api._get,
            f"api/exploration/tables/{quote(table_id, safe='')}/details",
            {"skip": skip, "limit": limit},
        )

    async def check_answerable(
        self, system: str, question: str, max_distance: float | None = None
    ) -> Any:
        """Grade how well the ontology covers the entities of a question, without running the agent.

        A cheap pre-flight: use it to decide whether the system can answer a question before ask_question, which is far slower.

        Parameters:
            system: The ontology system's slug, also its app's name.
            question: The question, in plain language.
            max_distance: The largest L2 vector distance at which a candidate still counts; lower is closer.

        Returns:
            The coverage of each entity in the question.
        """
        body: dict[str, Any] = {"question": question}
        if max_distance is not None:
            body["max_distance"] = max_distance
        return await _call(
            system, ontology_api._post, "api/question-entity-coverage", body
        )

    async def ask_question(
        self,
        system: str,
        question: str,
        conversation_id: str | None = None,
        evidence: str | None = None,
        ctx: Context | None = None,
    ) -> OntologyAnswer:
        """Ask an ontology system a question about its data: it resolves the question against its ontology, queries the system's semantic project and returns the answer with the semantic query, the SQL the semantic layer planned and the rows.

        It takes several model calls, typically tens of seconds, so use check_answerable first when unsure the question is in scope, and ask one well-formed question rather than several narrow ones.
        Each step is reported as progress.
        A question no metric answers comes back with a drafted metric, which only the member who asked confirms, in the app or with `hops ontology draft confirm`.
        Observers and Feature store restricted members get no chat.

        Parameters:
            system: The ontology system's slug, also its app's name.
            question: The question, in plain language.
            conversation_id: A conversation UUID to continue, so follow-up questions resolve against its earlier turns; a conversation takes one question at a time.
            evidence: Authoritative evidence given separately from the question.
            ctx: The MCP context, provided automatically.

        Returns:
            The answer, its semantic query, its SQL, at most 100 rows, a drafted metric when no metric answers it, and the passages of the system's documents it cites, by the numbers its text gives them.
        """
        events = ontology_api._ask(system, question, conversation_id, evidence)
        received: list[dict[str, Any]] = []
        steps = 0
        try:
            # The first step sends the request, which reads the connection; the
            # others only read its stream, so a switch need not wait for the answer.
            event = await run_sdk(next, events, None)
            while event is not None:
                received.append(event)
                if event.get("type") == "step" and ctx:
                    steps += 1
                    await ctx.report_progress(
                        progress=steps, message=ontology_api._step_line(event)
                    )
                event = await asyncio.to_thread(next, events, None)
            return OntologyAnswer(**ontology_api._answer(received))
        except RestAPIError as exc:
            raise _refused(exc, system) from exc
        except (RuntimeError, OSError) as exc:
            raise ToolError(f"{system}: {exc}") from exc

    async def check_readiness(self, system: str) -> OntologyReadiness:
        """Report whether an ontology system can answer questions: an ingested source, a catalog of it and a compiled ontology are all required.

        Use it before the first question to an unfamiliar system, and whenever ask_question comes back empty: it separates a system that is not set up from a question that was not understood.
        Facts the caller may not read are listed as unverified, not as blockers.

        Parameters:
            system: The ontology system's slug, also its app's name.

        Returns:
            The verdict, with what blocks it.
        """
        return OntologyReadiness(**await _call(system, ontology_api._readiness))

    async def list_documents(self, system: str) -> Any:
        """List the documents an ontology system reads: the glossaries and guides of its project whose statements its chat answers from and cites.

        Use it to see which documents a system knows and whether each was read, before asking a question about them.

        Parameters:
            system: The ontology system's slug, also its app's name.

        Returns:
            Each document's id, path, kinds (glossary, guide or both, or other, only indexed for search), status and error, its pages with text, scanned, skipped and failed, its passages, how many of its statements are extracted and certified, and its link, the file's address in the Hopsworks file browser relative to the Hopsworks host.
        """
        return await _call(system, ontology_api._documents)

    async def list_document_items(
        self,
        system: str,
        kinds: list[str] | None = None,
        states: list[str] | None = None,
        document_id: str | None = None,
    ) -> Any:
        """List what an ontology system's documents state: terms with definitions and synonyms, acronyms, processes with their steps, roles and systems, business rules, the relationships between terms, and descriptions of tables and columns, each with where a document states it.

        A statement is `extracted` until a person certifies or rejects it in the app or with `hops ontology documents`.
        The quotes are given only to a member whose role may read the documents' passages.

        Parameters:
            system: The ontology system's slug, also its app's name.
            kinds: Only these kinds: Term, Acronym, Role, System, Process, Step, BusinessRule, IS_A, PART_OF, RELATED_TO, PERFORMS, USES, ABOUT, SAME_AS or addition.
            states: Only these states: extracted, certified or rejected.
            document_id: Only this document's statements, its id from list_documents.

        Returns:
            The statements, each with its kind, id, name, text, synonyms, ends, state and citations.
        """
        return await _call(
            system,
            ontology_api._document_items,
            kinds or (),
            states or (),
            document_id,
        )
