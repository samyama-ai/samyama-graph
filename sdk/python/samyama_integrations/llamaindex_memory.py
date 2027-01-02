"""LlamaIndex chat memory kept in Samyama Smriti (#2134, Smriti Phase 6).

``SamyamaChatMemory`` implements LlamaIndex's ``BaseMemory``, the memory a
chat engine or agent reads its history from and writes each turn to::

    import samyama
    from llama_index.core.chat_engine import SimpleChatEngine
    from samyama_integrations.llamaindex_memory import SamyamaChatMemory

    client = samyama.SamyamaClient.embedded()      # or SamyamaClient.connect(url)
    memory = SamyamaChatMemory.from_defaults(client=client, session_id="user-42")
    engine = SimpleChatEngine.from_defaults(llm=llm, memory=memory)

What is stored, so it can be read with plain Cypher:

* every message is one ``:AgentEpisode``, written by
  ``agent.memory.remember`` (#2099) in the memory's session (``session_id``,
  default ``llamaindex-chat``), with the memory's ``agent_id``, ``user_id``
  and ``namespace`` when they are set. Its ``content`` is the message's text
  (``[<role> message]`` for a message with none, since an episode needs
  content), so ``agent.memory.recall`` finds it as it finds any other
  episode;
* on the same node, the message itself: ``chat_index`` (its position in the
  session, from 0), ``chat_role`` and ``chat_message`` (the whole
  ``ChatMessage`` as JSON, so it reads back exactly as it was put, with its
  blocks and ``additional_kwargs``).

``AgentEpisode`` is agent memory (#2242): left out of a default export, since
a conversation is a user's data, and kept in one written with
``export_snapshot(path, include_agent_memory=True)``.

``get_all()`` returns the session's messages in order. ``reset()`` deletes
them, and only them: other episodes in the same session (written by
something else through ``remember``) are left. ``set(messages)`` is
``reset()`` and then a ``put`` of each.

``get(input=None)`` returns what to put in the prompt:

* the most recent messages that fit ``token_limit``, trimmed as LlamaIndex's
  ``ChatMemoryBuffer`` trims them (with its tokenizer, honouring
  ``initial_token_count``, and never starting on an assistant or tool
  message);
* when ``input`` is given and ``include_context`` is on (the default), first
  one system message with the long-term memory that matches the input:
  ``agent.memory.compile_context(scope, input, budget)`` (#2133). ``scope``
  is the memory's own keys, ``{session_id, agent_id, user_id, namespace}``
  (the ones that are set), so it reads only memory this conversation may
  see. ``budget`` is ``context_token_limit`` (default a quarter of
  ``token_limit``), never more than is left of ``token_limit`` after the
  newest message, which the context never pushes out.

  The engine compiles three sections: Facts and Procedures that match the
  input, then the session's Recent conversation. The recent turns are
  already the messages above, so the context message keeps the facts and
  procedures only, each with its ``(memory:<id>)`` citation. Facts come from
  whatever writes them -- ``remember`` with relations, or consolidation; a
  plain chat with nothing else writing to memory has none, and then there is
  no context message.

  The engine estimates tokens (four characters to one); the message is
  counted again with the memory's tokenizer, compiled again with a smaller
  budget when it is over (up to three tries, dropping the lowest-priority
  entries), and left out if it still does not fit, so the whole result stays
  within ``token_limit``.

A message's ``chat_index`` is one more than the session's highest, read just
before the write. Two writers putting to the same session at the same time
can take the same index; ``get_all`` then orders them by node id.

The client binds no parameters, so every value written into a statement goes
through ``_cypher.literal`` -- the escaping every adapter here uses -- and
cannot change the statement.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional

from ._cypher import literal, rows

try:  # pragma: no cover - which branch runs depends on the environment
    from llama_index.core.base.llms.types import ChatMessage, MessageRole
    from llama_index.core.bridge.pydantic import Field, field_validator
    from llama_index.core.llms.llm import LLM
    from llama_index.core.memory.types import BaseMemory
    from llama_index.core.utils import get_tokenizer
except ImportError as exc:  # pragma: no cover
    raise ImportError(
        "samyama_integrations.llamaindex_memory needs llama-index-core: "
        "pip install 'samyama[llamaindex]'"
    ) from exc

__all__ = [
    "SamyamaChatMemory",
    "EPISODE_LABEL",
    "DEFAULT_SESSION",
    "DEFAULT_TOKEN_LIMIT",
    "CONTEXT_HEADER",
]

#: The label every message is stored under: the episode ``remember`` writes.
EPISODE_LABEL = "AgentEpisode"
#: The session the messages are remembered in, unless given.
DEFAULT_SESSION = "llamaindex-chat"
#: ``token_limit`` when neither it nor an LLM is given (as ChatMemoryBuffer).
DEFAULT_TOKEN_LIMIT = 3000
#: The share of an LLM's context window ``from_defaults`` gives the memory.
DEFAULT_TOKEN_LIMIT_RATIO = 0.75
#: The first line of the context message.
CONTEXT_HEADER = "Long-term memory relevant to this conversation:"

_SCOPE_KEYS = ("agent_id", "user_id", "namespace")
#: The engine's token estimate: characters per token (``CHARS_PER_TOKEN`` in
#: ``src/agent/context.rs``).
_CHARS_PER_TOKEN = 4


def _now_ms() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)


def _role(message: ChatMessage) -> str:
    role = message.role
    return role.value if isinstance(role, MessageRole) else str(role)


def _facts_and_procedures(markdown: str, ids: List[Any]) -> str:
    """The part of compiled context *markdown* up to the last of *ids*.

    Each entry ends with `` (memory:<id>)`` and the facts and procedures come
    first, in the order the engine returns their ids, so the cut after the
    last one's citation drops the Recent conversation section. The citations
    are looked for in order, each after the one before, so text inside an
    entry cannot move the cut past the real end; when one is not found the
    format is not what this expects, and nothing is kept rather than a guess.
    """
    end = 0
    for node_id in ids:
        marker = f" (memory:{node_id})"
        at = markdown.find(marker, end)
        if at < 0:
            return ""
        end = at + len(marker)
    return markdown[:end].strip()


class SamyamaChatMemory(BaseMemory):
    """LlamaIndex's ``BaseMemory`` over Smriti episodic memory.

    Args:
        client: a ``samyama.SamyamaClient``, embedded or remote.
        graph: the graph (tenant) to read and write. Default ``"default"``.
        session_id: the Smriti session the conversation is remembered in.
        agent_id, user_id, namespace: written on every message and used, with
            ``session_id``, as the scope ``compile_context`` reads with.
        token_limit: the most tokens ``get`` returns.
        include_context: whether ``get(input)`` adds the context message.
        context_token_limit: the most tokens of that message. Default a
            quarter of ``token_limit``.
        tokenizer_fn: counts tokens, as in ``ChatMemoryBuffer``.
    """

    client: Any = Field(exclude=True, description="A samyama.SamyamaClient.")
    graph: str = Field(default="default")
    session_id: str = Field(default=DEFAULT_SESSION)
    agent_id: Optional[str] = Field(default=None)
    user_id: Optional[str] = Field(default=None)
    namespace: Optional[str] = Field(default=None)
    token_limit: int = Field(default=DEFAULT_TOKEN_LIMIT, gt=0)
    include_context: bool = Field(default=True)
    context_token_limit: Optional[int] = Field(default=None, gt=0)
    tokenizer_fn: Callable[[str], List] = Field(default_factory=get_tokenizer, exclude=True)

    @field_validator("session_id")
    @classmethod
    def _session_not_blank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("session_id must be a non-empty string")
        return value

    def model_post_init(self, __context: Any) -> None:
        # Messages are looked up by session; an index keeps that from reading
        # every episode. One that already exists is not an error.
        try:
            self._q(f"CREATE INDEX ON :{EPISODE_LABEL}(session_id)")
        except Exception:  # noqa: BLE001 -- already there, or refused remotely
            pass

    @classmethod
    def class_name(cls) -> str:
        return "SamyamaChatMemory"

    @classmethod
    def from_defaults(
        cls,
        client: Any = None,
        chat_history: Optional[List[ChatMessage]] = None,
        llm: Optional[LLM] = None,
        session_id: Optional[str] = None,
        chat_store_key: Optional[str] = None,
        token_limit: Optional[int] = None,
        **kwargs: Any,
    ) -> "SamyamaChatMemory":
        """A memory as ``ChatMemoryBuffer.from_defaults`` makes one.

        ``chat_store_key`` is taken as the session when ``session_id`` is not
        given, so code written for a chat store keeps its keys. With an
        ``llm`` and no ``token_limit``, the limit is three quarters of the
        model's context window. ``chat_history``, when given, replaces the
        session's messages. Other keyword arguments are the fields.
        """
        if client is None:
            raise ValueError("SamyamaChatMemory needs a client: SamyamaClient.embedded() or .connect(url)")
        if token_limit is None:
            if llm is not None:
                token_limit = int(llm.metadata.context_window * DEFAULT_TOKEN_LIMIT_RATIO)
            else:
                token_limit = DEFAULT_TOKEN_LIMIT
        memory = cls(
            client=client,
            session_id=session_id or chat_store_key or DEFAULT_SESSION,
            token_limit=token_limit,
            **kwargs,
        )
        if chat_history is not None:
            memory.set(chat_history)
        return memory

    # ----------------------------------------------------------- internals --

    def _q(self, cypher: str) -> Any:
        return self.client.query(cypher, self.graph)

    def _rows(self, cypher: str) -> List[Dict[str, Any]]:
        return rows(self._q(cypher))

    def _mine(self, var: str = "e") -> str:
        """The condition that an episode is one of this session's messages."""
        return (
            f"{var}.session_id = {literal(self.session_id)} "
            f"AND {var}.chat_index IS NOT NULL"
        )

    def _keys(self) -> Dict[str, str]:
        """The memory's agent, user and namespace keys that are set."""
        return {k: getattr(self, k) for k in _SCOPE_KEYS if getattr(self, k)}

    def _token_count(self, messages: List[ChatMessage]) -> int:
        """As ``ChatMemoryBuffer`` counts: the contents, joined by spaces."""
        if not messages:
            return 0
        return len(self.tokenizer_fn(" ".join(str(m.content) for m in messages)))

    def _fit(
        self, prefix: List[ChatMessage], history: List[ChatMessage], initial: int
    ) -> Optional[List[ChatMessage]]:
        """The newest messages of *history* that fit after *prefix*, trimmed
        as ``ChatMemoryBuffer.get`` trims; ``None`` when none fit."""
        count = len(history)
        while (
            count > 0
            and self._token_count(prefix + history[-count:]) + initial > self.token_limit
        ):
            count -= 1
            # The history cannot start on an assistant message, and a tool
            # message needs the assistant message before it.
            while count > 0 and history[-count].role in (
                MessageRole.TOOL,
                MessageRole.ASSISTANT,
            ):
                count -= 1
        if count == 0 and history:
            return None
        if self._token_count(prefix) + initial > self.token_limit:
            return None
        return history[-count:] if count else []

    def _compiled(self, text: str, budget: int) -> str:
        scope = {"session_id": self.session_id, **self._keys()}
        found = self._rows(
            "CALL agent.memory.compile_context("
            f"{literal(scope)}, {literal(text)}, {int(budget)}) "
            "YIELD context_markdown, facts_used, procedural_rules_used "
            "RETURN context_markdown AS md, facts_used AS facts, "
            "procedural_rules_used AS rules"
        )
        if not found:
            return ""
        r = found[0]
        return _facts_and_procedures(
            r["md"] or "", list(r["facts"] or []) + list(r["rules"] or [])
        )

    def _context(self, text: str, room: int) -> Optional[ChatMessage]:
        """The context message for *text* in at most *room* tokens, or
        ``None`` when there is nothing to say or it does not fit."""
        budget = min(self.context_token_limit or max(1, self.token_limit // 4), room)
        for _ in range(3):
            if budget < 1:
                return None
            compiled = self._compiled(text, budget)
            if not compiled:
                return None
            message = ChatMessage(
                role=MessageRole.SYSTEM, content=f"{CONTEXT_HEADER}\n\n{compiled}"
            )
            used = self._token_count([message])
            if used <= room:
                return message
            # The engine's estimate was low for this text. Ask again for as
            # much less as it was over, measured on what was kept (the budget
            # itself also paid for the conversation, which was dropped), so
            # the lowest-priority entries go first.
            estimate = -(-len(compiled) // _CHARS_PER_TOKEN)
            smaller = estimate * room // used
            budget = smaller if smaller < budget else budget - 1
        return None

    # ------------------------------------------------------------- the API --

    def get(
        self, input: Optional[str] = None, initial_token_count: int = 0, **kwargs: Any
    ) -> List[ChatMessage]:
        """The prompt's history: the long-term context for *input*, when
        there is any, then the newest messages that fit ``token_limit``."""
        if initial_token_count > self.token_limit:
            raise ValueError("Initial token count exceeds token limit")
        history = self.get_all()
        if input and input.strip() and self.include_context:
            # Room for the context after the newest message, which it must
            # not push out.
            room = (
                self.token_limit - initial_token_count - self._token_count(history[-1:])
            )
            context = self._context(input, room)
            if context is not None:
                kept = self._fit([context], history, initial_token_count)
                if kept is not None:
                    return [context] + kept
        kept = self._fit([], history, initial_token_count)
        # As ChatMemoryBuffer: one message longer than the limit comes back
        # alone, so the LLM reports it rather than the history going missing.
        return history[-1:] if kept is None else kept

    def get_all(self) -> List[ChatMessage]:
        """Every message of the session, in the order they were put."""
        found = self._rows(
            f"MATCH (e:{EPISODE_LABEL}) WHERE {self._mine()} "
            "RETURN e.chat_message AS message, e.chat_index AS i, id(e) AS id"
        )
        found.sort(key=lambda r: (r["i"], r["id"]))
        return [ChatMessage.model_validate_json(r["message"]) for r in found]

    def put(self, message: ChatMessage) -> None:
        """Remember *message* as the session's next episode."""
        last = self._rows(
            f"MATCH (e:{EPISODE_LABEL}) WHERE {self._mine()} "
            "RETURN max(e.chat_index) AS last"
        )
        index = 0
        if last and last[0]["last"] is not None:
            index = int(last[0]["last"]) + 1
        role = _role(message)
        text = message.content if isinstance(message.content, str) else ""
        episode: Dict[str, Any] = {
            "content": text if text.strip() else f"[{role} message]",
            "observed_at": _now_ms(),
            **self._keys(),
        }
        self._q(
            "CALL agent.memory.remember("
            f"{literal(self.session_id)}, {literal(episode)}, [], [], null) "
            f"YIELD episode_id MATCH (e:{EPISODE_LABEL}) WHERE id(e) = episode_id "
            f"SET e.chat_index = {index}, e.chat_role = {literal(role)}, "
            f"e.chat_message = {literal(message.model_dump_json())}"
        )

    def set(self, messages: List[ChatMessage]) -> None:
        """Replace the session's messages with *messages*."""
        self.reset()
        for message in messages:
            self.put(message)

    def reset(self) -> None:
        """Delete the session's messages; other episodes in it stay."""
        self._q(f"MATCH (e:{EPISODE_LABEL}) WHERE {self._mine()} DETACH DELETE e")
