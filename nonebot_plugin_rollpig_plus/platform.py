from __future__ import annotations

from dataclasses import dataclass
from types import SimpleNamespace
from collections.abc import Awaitable, Callable, Iterable
from typing import Annotated, Any

from nonebot.adapters import Bot, Event as RawEvent, Message
from nonebot.params import Depends
from pydantic import ConfigDict
from arclet.alconna import Alconna, Args
from nonebot.rule import Rule
from nonebot_plugin_alconna import Reply, UniMessage, on_alconna
from nonebot_plugin_alconna.params import AlconnaArg
from nonebot_plugin_alconna.uniseg import (
    At, Emoji, Receipt, Target, get_message_id, get_target, message_reaction,
)
from nonebot_plugin_uninfo import SceneType, Session, UniSession, get_interface


class MessageSegment:
    """Compatibility constructors that produce adapter-neutral message segments."""

    @staticmethod
    def text(value: str) -> UniMessage:
        return UniMessage.text(value)

    @staticmethod
    def image(value: str | bytes) -> UniMessage:
        if isinstance(value, bytes):
            return UniMessage.image(raw=value)
        return UniMessage.image(url=value)

    @staticmethod
    def reply(message_id: str | int) -> UniMessage:
        return UniMessage(Reply(str(message_id)))

    @staticmethod
    def at(user_id: str | int) -> UniMessage:
        return UniMessage.at(str(user_id))


ReactionReader = Callable[[Bot, str, str], Awaitable[Iterable[str]]]
_reaction_readers: dict[str, ReactionReader] = {}


def register_reaction_reader(adapter_name: str, reader: ReactionReader) -> None:
    """Register adapter-specific reaction-user lookup behind a generic boundary."""

    _reaction_readers[str(adapter_name).casefold()] = reader


async def get_reaction_users(bot: Bot, message_id: str, emoji: str) -> set[str]:
    adapter = getattr(bot, "adapter", None)
    adapter_name = adapter.get_name().casefold() if adapter else ""
    reader = _reaction_readers.get(adapter_name)
    if reader is None:
        # Adapters may expose this optional capability directly without a plugin bridge.
        reader = getattr(bot, "get_message_reaction_users", None)
    if reader is None:
        raise NotImplementedError(
            f"adapter {adapter_name!r} does not expose reaction-user lookup"
        )
    users = await reader(bot, str(message_id), str(emoji))
    return {str(user_id) for user_id in users if user_id is not None and str(user_id)}


async def add_reaction(receipt: Receipt, emoji: str) -> bool:
    if not receipt.reactionable:
        return False
    await receipt.reaction(Emoji(str(emoji)))
    return True


async def add_reaction_to_event(bot: Bot, event: RawEvent, message_id: str, emoji: str) -> bool:
    await message_reaction(Emoji(str(emoji)), message_id=str(message_id), event=event, bot=bot)
    return True


@dataclass
class EventContext:
    bot: Bot
    raw_event: RawEvent
    session: Session | None
    message: UniMessage
    message_id: str
    user_id: str
    self_id: str
    group_id: str
    sender: Any
    reply: Any = None
    to_me: bool = False

    __pydantic_config__ = ConfigDict(arbitrary_types_allowed=True)

    @classmethod
    def from_event(cls, bot: Bot, event: RawEvent, session: Session | None) -> EventContext:
        message = UniMessage.of(event.get_message(), bot=bot)
        user = session.user if session else None
        member = session.member if session else None
        scene = session.scene if session else None
        raw_sender = getattr(event, "sender", None)
        raw_user_id = user.id if user else getattr(raw_sender, "user_id", None) or event.get_user_id()
        sender = SimpleNamespace(
            user_id=str(raw_user_id),
            card=(member.nick if member else None) or getattr(raw_sender, "card", "") or (user.nick if user else None) or "",
            nickname=(user.name if user else None) or getattr(raw_sender, "nickname", None) or str(raw_user_id),
            role=(member.role.name if member and member.role else getattr(raw_sender, "role", "")),
        )
        reply = next(iter(message.get(Reply)), None)
        if reply is None:
            reply = getattr(event, "reply", None)
        self_id = str(session.self_id) if session else str(getattr(bot, "self_id", ""))
        group_id = scene.id if scene and scene.type == SceneType.GROUP else str(getattr(event, "group_id", "") or "")
        return cls(
            bot=bot,
            raw_event=event,
            session=session,
            message=message,
            message_id=_message_id(event, bot),
            user_id=sender.user_id,
            self_id=self_id,
            group_id=group_id,
            sender=sender,
            reply=reply,
            to_me=any(getattr(segment, "target", None) == self_id for segment in message),
        )

    @property
    def original_message(self) -> UniMessage:
        return self.message

    @property
    def time(self):
        return getattr(self.raw_event, "time", None)

    def get_message(self) -> UniMessage:
        return self.message

    def get_plaintext(self) -> str:
        return self.message.extract_plain_text()


def _message_id(event: RawEvent, bot: Bot) -> str:
    try:
        return get_message_id(event, bot)
    except Exception:
        return ""


async def _event_context(bot: Bot, event: RawEvent, session: Session | None = UniSession()) -> EventContext:
    return EventContext.from_event(bot, event, session)


Event = Annotated[Any, Depends(_event_context)]
RollpigEvent = Event


def is_group_event(event: EventContext | None) -> bool:
    return isinstance(event, EventContext) and bool(event.group_id)


async def event_target(bot: Bot, event: RawEvent) -> Target:
    try:
        return get_target(event, bot)
    except Exception:
        context = await _event_context(bot, event)
        if not context.session:
            raise
        scene = context.session.scene
        if scene.type == SceneType.PRIVATE:
            return Target(
                scene.id, private=True, self_id=context.self_id,
            )
        if scene.type == SceneType.GROUP:
            return Target(scene.id, self_id=context.self_id)
        return Target(
            scene.id,
            parent_id=scene.parent.id if scene.parent else "",
            channel=True,
            self_id=context.self_id,
        )


async def send_to_target(target: Target, message: str | UniMessage, bot: Bot | None = None):
    unified = message if isinstance(message, UniMessage) else UniMessage(message)
    return await unified.send(target, bot=bot)


def group_target(group_id: str, bot: Bot | None = None) -> Target:
    return Target(
        str(group_id),
        self_id=str(getattr(bot, "self_id", "")) if bot is not None else None,
    )


async def send_to_event(bot: Bot, event: EventContext, message: str | UniMessage):
    target = await event_target(bot, event.raw_event)
    return await send_to_target(target, message, bot=bot)


async def get_member(bot: Bot, group_id: str, user_id: str):
    try:
        interface = get_interface(bot)
    except (AttributeError, LookupError):
        return None
    if interface is None:
        return None
    return await interface.get_member(SceneType.GROUP, str(group_id), str(user_id))


async def get_members(bot: Bot, group_id: str):
    try:
        interface = get_interface(bot)
    except (AttributeError, LookupError):
        return []
    if interface is None:
        return []
    return await interface.get_members(SceneType.GROUP, str(group_id))


async def get_group_scenes(bot: Bot):
    try:
        interface = get_interface(bot)
    except (AttributeError, LookupError):
        return []
    if interface is None:
        return []
    return await interface.get_scenes(SceneType.GROUP)


async def _optional_bot_mention(bot: Bot, event: RawEvent) -> bool:
    message = UniMessage.of(event.get_message(), bot=bot)
    if not message or not isinstance(message[0], At):
        return True
    return message[0].flag == "user" and message[0].target == str(bot.self_id)


def on_command(command: str, *, aliases: set[str] | tuple[str, ...] | None = None, **kwargs):
    """Register a cross-adapter command with an optional plain-text argument."""
    alconna = Alconna(["", At], command, Args["arg", str, ""])
    extra_rule = kwargs.pop("rule", None)
    # AlconnaArg dependencies are populated by AlconnaRule only after parsing.
    # Put caller rules in ``after_rule`` so checks such as command_has_no_argument
    # do not run during the initial matcher rule phase with an empty state.
    if extra_rule is not None:
        kwargs["after_rule"] = (
            extra_rule if isinstance(extra_rule, Rule) else Rule(extra_rule)
        )
    kwargs["rule"] = Rule(_optional_bot_mention)
    return on_alconna(alconna, aliases=aliases, **kwargs)


__all__ = [
    "Bot", "Event", "Message", "MessageSegment", "RollpigEvent", "EventContext",
    "is_group_event", "event_target", "send_to_target", "send_to_event", "get_member", "get_members",
    "UniMessage", "Target", "Reply",
    "on_command", "AlconnaArg", "message_reaction",
    "register_reaction_reader", "get_reaction_users", "add_reaction", "ReactionReader",
    "add_reaction_to_event",
]
