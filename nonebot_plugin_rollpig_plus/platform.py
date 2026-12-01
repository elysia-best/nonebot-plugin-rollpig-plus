from __future__ import annotations

from dataclasses import dataclass
from types import SimpleNamespace
from typing import Annotated, Any

from nonebot.adapters import Bot, Event as RawEvent, Message
from nonebot.params import Depends
from arclet.alconna import Alconna, Args
from nonebot_plugin_alconna import Reply, UniMessage, on_alconna
from nonebot_plugin_alconna.params import AlconnaArg
from nonebot_plugin_alconna.uniseg import Target, get_message_id, get_target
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

    @classmethod
    def from_event(cls, bot: Bot, event: RawEvent, session: Session | None) -> EventContext:
        message = UniMessage.of(event.get_message(), bot=bot)
        user = session.user if session else None
        member = session.member if session else None
        scene = session.scene if session else None
        sender = SimpleNamespace(
            user_id=str(user.id) if user else str(event.get_user_id()),
            card=(member.nick if member else None) or (user.nick if user else None) or "",
            nickname=(user.name if user else None) or str(event.get_user_id()),
            role=(member.role.name if member and member.role else ""),
        )
        reply = next(iter(message.get(Reply)), None)
        self_id = str(session.self_id) if session else str(bot.self_id)
        return cls(
            bot=bot,
            raw_event=event,
            session=session,
            message=message,
            message_id=_message_id(event, bot),
            user_id=sender.user_id,
            self_id=self_id,
            group_id=scene.id if scene and scene.type == SceneType.GROUP else "",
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


RollpigEvent = Annotated[EventContext, Depends(_event_context)]
Event = Annotated[EventContext, Depends(_event_context)]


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
        self_id=str(bot.self_id) if bot is not None else None,
    )


async def send_to_event(bot: Bot, event: EventContext, message: str | UniMessage):
    target = await event_target(bot, event.raw_event)
    return await send_to_target(target, message, bot=bot)


async def get_member(bot: Bot, group_id: str, user_id: str):
    interface = get_interface(bot)
    if interface is None:
        return None
    return await interface.get_member(SceneType.GROUP, str(group_id), str(user_id))


async def get_members(bot: Bot, group_id: str):
    interface = get_interface(bot)
    if interface is None:
        return []
    return await interface.get_members(SceneType.GROUP, str(group_id))


async def get_group_scenes(bot: Bot):
    interface = get_interface(bot)
    if interface is None:
        return []
    return await interface.get_scenes(SceneType.GROUP)


def on_command(command: str, *, aliases: set[str] | tuple[str, ...] | None = None, **kwargs):
    """Register a cross-adapter command with an optional plain-text argument."""
    alconna = Alconna(command, Args["arg", str, ""])
    return on_alconna(alconna, aliases=aliases, **kwargs)


__all__ = [
    "Bot", "Event", "Message", "MessageSegment", "RollpigEvent", "EventContext",
    "is_group_event", "event_target", "send_to_target", "send_to_event", "get_member", "get_members",
    "UniMessage", "Target", "Reply",
    "on_command", "AlconnaArg",
]
