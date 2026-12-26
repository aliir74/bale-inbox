"""Photos, videos, voice, audio and files, in both directions."""

from __future__ import annotations

import asyncio

import pytest
from conftest import eventually
from fake_bale import FAMILY, OMID, SARA, document
from pb import pb

from bale_inbox import bridge
from bale_inbox.bale.models import Content, parse_content
from bale_inbox.bale.session import NotConnected
from bale_inbox.bale.wire import Message
from bale_inbox.telegram import DOWNLOAD_LIMIT, UPLOAD_LIMIT

SIZE = {1: 640, 2: 480}
LIST = 16 * 1024  # larger than one read of the transfer loops would hide a cut


def body(mark: str) -> bytes:
    return mark.encode() * LIST


def last_sent(world, peer) -> tuple[Content, Message]:
    """The newest message in a Bale chat: parsed, and the raw kind-specific part."""
    content = Message(world.bale.chats[peer][-1].content)
    file = content.sub(4)
    return parse_content(content), (file and file.sub(7)) or Message(b"")


def copies(world, name: str) -> list:
    topic = world.telegram.topic(name)
    return [m for m in world.telegram.shown.values() if m.topic == topic and not m.buttons][1:]


@pytest.fixture(autouse=True)
def quick_retries(monkeypatch):
    monkeypatch.setattr(bridge, "_backoff", lambda tries: 0.02)


# ---- Bale to Telegram ----


@pytest.mark.parametrize(
    ("ext", "name", "mime", "kind"),
    [
        ({1: SIZE}, "a.jpg", "image/jpeg", "photo"),
        ({2: SIZE | {3: 4000}}, "a.mp4", "video/mp4", "video"),
        ({3: {1: 4000}}, "a.ogg", "audio/ogg", "voice"),
        ({4: SIZE | {3: 4000}}, "a.mp4", "video/mp4", "animation"),
        ({5: {1: 4000}}, "a.mp3", "audio/mpeg", "audio"),
        (None, "گزارش.pdf", "application/pdf", "document"),
    ],
)
async def test_media_arrives_intact(world, ext, name, mime, kind):
    await world.start()
    await world.sync(SARA, "Sara")
    world.bale.files[7] = body("in")
    await world.bale.write(
        SARA, SARA.id, document(7, name, mime, len(body("in")), ext, "سلام 🌿 *not bold*")
    )
    shown = (await eventually(lambda: copies(world, "Sara")))[0]
    assert (shown.kind, shown.file, shown.text) == (kind, body("in"), "سلام 🌿 *not bold*")
    assert shown.file_name == name
    await eventually(lambda: not list((world.dir / "media").iterdir()))


async def test_group_media_names_the_sender(world):
    await world.start()
    await world.sync(FAMILY, "Family")
    world.bale.files[7] = body("in")
    await world.bale.write(
        FAMILY, OMID.id, document(7, "a.jpg", "image/jpeg", 9, {1: SIZE}, "look")
    )
    await eventually(lambda: "<photo> Omid\nlook" in world.telegram.chat("Family"))


async def test_long_caption_follows_the_photo(world):
    await world.start()
    await world.sync(SARA, "Sara")
    world.bale.files[7] = body("in")
    caption = "متن 🌿 " * 400
    await world.bale.write(SARA, SARA.id, document(7, "a.jpg", "image/jpeg", 9, {1: SIZE}, caption))
    shown = await eventually(lambda: len(found := copies(world, "Sara")) >= 2 and found)
    assert (shown[0].kind, shown[0].text) == ("photo", "")
    assert "".join(m.text for m in shown[1:]) == caption


async def test_photo_that_telegram_refuses_is_sent_as_a_file(world):
    await world.start()
    await world.sync(SARA, "Sara")
    world.telegram.refuse_kinds = {"photo"}
    world.bale.files[7] = body("in")
    await world.bale.write(SARA, SARA.id, document(7, "a.jpg", "image/jpeg", 9, {1: SIZE}, "tall"))
    shown = (await eventually(lambda: copies(world, "Sara")))[0]
    assert (shown.kind, shown.file, shown.text) == ("document", body("in"), "tall")


async def test_media_that_cannot_be_copied_leaves_a_visible_line(world):
    await world.start()
    await world.sync(SARA, "Sara")
    video = {2: SIZE | {3: 4000}}
    await world.bale.write(
        SARA, SARA.id, document(7, "a.mp4", "video/mp4", UPLOAD_LIMIT + 1, video, "big one")
    )
    await world.bale.write(SARA, SARA.id, document(8, "b.mp4", "video/mp4", 9, video, "lost one"))
    await world.bale.write(SARA, SARA.id, "after")
    await eventually(lambda: "after" in world.telegram.chat("Sara"))
    big, lost = world.telegram.chat("Sara")[1:3]
    assert "Too large for Telegram" in big and big.endswith("\nbig one")
    assert "did not deliver" in lost and lost.endswith("\nlost one")


async def test_a_wrong_size_does_not_block_the_chat(world, monkeypatch):
    monkeypatch.setattr(bridge, "UPLOAD_LIMIT", 100)
    await world.start()
    await world.sync(SARA, "Sara")
    world.bale.files[7] = b"x" * 200
    await world.bale.write(SARA, SARA.id, document(7, "a.pdf", "application/pdf", 0, None, "big"))
    await world.bale.write(SARA, SARA.id, "after")
    await eventually(lambda: "after" in world.telegram.chat("Sara"))
    assert "Too large for Telegram" in world.telegram.chat("Sara")[1]


async def test_media_waits_while_bale_is_away(world):
    await world.start()
    await world.sync(SARA, "Sara")
    await world.bale.go_down()
    await eventually(lambda: not world.user.online)
    media = parse_content(Message(pb(document(7, "a.jpg", "image/jpeg", 9, {1: SIZE})))).media
    with pytest.raises(NotConnected):
        await world.user.download(media, world.dir / "x")
    (world.dir / "y").write_bytes(b"y")
    with pytest.raises(NotConnected):
        await world.user.upload(world.dir / "y", "y", "text/plain", SARA, 1, "file")


async def test_opting_out_during_a_download_shows_nothing(world, monkeypatch):
    await world.start()
    await world.sync(SARA, "Sara")
    download, started, ignored = world.user.download, asyncio.Event(), asyncio.Event()
    arrived = []

    async def slow(media, path):
        started.set()
        await ignored.wait()
        await download(media, path)
        arrived.append(path.read_bytes())

    monkeypatch.setattr(world.user, "download", slow)
    world.bale.files[7] = body("in")
    await world.bale.write(SARA, SARA.id, document(7, "a.jpg", "image/jpeg", 9, {1: SIZE}, "no"))
    await eventually(started.is_set)
    world.telegram.press(world.telegram.panel("Sara"), "Stop")
    await eventually(lambda: world.telegram.panel("Sara").text.startswith("Ignored"))
    ignored.set()
    await world.delivered()
    assert arrived == [body("in")]
    assert world.telegram.chat("Sara") == ["hello"]
    assert not list((world.dir / "media").iterdir())


def sticker(large: int, small: int = 0) -> dict:
    """Bale's sticker content, as seen in live messages."""

    def image(file_id: int, side: int) -> dict:
        return {1: {1: file_id, 2: 9, 3: {1: 1}}, 2: side, 3: side, 4: len(body("in"))}

    return {12: {1: {1: 5}, 3: image(large, 512), 4: image(small, 256), 5: {1: 6}}}


@pytest.mark.parametrize("content", [sticker(7, 8), sticker(0, 7)])
async def test_sticker_arrives_as_a_sticker(world, content):
    await world.start()
    await world.sync(SARA, "Sara")
    world.bale.files[7] = body("in")
    await world.bale.write(SARA, SARA.id, content)
    await world.bale.write(SARA, SARA.id, "after")
    await eventually(lambda: "after" in world.telegram.chat("Sara"))
    shown, after = copies(world, "Sara")
    assert (shown.kind, shown.file, shown.text) == ("sticker", body("in"), "")
    assert shown.file_name == "sticker.webp"
    assert after.text == "after"


async def test_group_sticker_keeps_the_sender(world):
    await world.start()
    await world.sync(FAMILY, "Family")
    world.bale.files[7] = body("in")
    await world.bale.write(FAMILY, OMID.id, sticker(7))
    await eventually(lambda: "<photo> Omid" in [t.strip() for t in world.telegram.chat("Family")])


@pytest.mark.parametrize("content", [{12: {1: 5}}, {99: {1: 5}}])
async def test_unknown_content_is_announced(world, content):
    await world.start()
    await world.sync(SARA, "Sara")
    await world.bale.write(SARA, SARA.id, content)
    await eventually(lambda: "can only be seen in Bale" in world.telegram.chat("Sara")[-1])


# ---- Telegram to Bale ----


@pytest.mark.parametrize(
    ("field", "extra", "kind", "seconds_at"),
    [
        ("video", {"width": 640, "height": 480, "duration": 4}, "video", 3),
        ("voice", {"duration": 4}, "voice", 1),
        ("animation", {"width": 640, "height": 480, "duration": 4}, "gif", 3),
        ("video_note", {"length": 480, "duration": 4}, "video", 3),
        ("audio", {"duration": 4, "file_name": "song.mp3"}, "audio", 1),
        ("document", {"file_name": "گزارش.pdf", "mime_type": "application/pdf"}, "file", 0),
    ],
)
async def test_owner_media_reaches_bale_intact(world, field, extra, kind, seconds_at):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.telegram.files["f1"] = body("out")
    content = {field: {"file_id": "f1", "file_size": 9, **extra}, "caption": "سلام 🌿"}
    if field == "animation":
        content["document"] = content[field]  # Telegram fills both
    message = world.telegram.message(topic, **content)
    world.telegram.feed(message=message)
    await eventually(lambda: world.telegram.reactions.get(message["message_id"]) == "👍")
    sent, ext = last_sent(world, SARA)
    assert (sent.media.kind, sent.text) == (kind, "سلام 🌿")
    assert world.bale.files[sent.media.file_id] == body("out")
    assert sent.media.size == len(body("out"))
    if "file_name" in extra:
        assert sent.media.name == extra["file_name"]
    if seconds_at:
        number = {"video": 2, "voice": 3, "gif": 4, "audio": 5}[kind]
        assert ext.sub(number).int(seconds_at) == 4000
    await eventually(lambda: not list((world.dir / "media").iterdir()))
    await world.quiet()
    assert len(copies(world, "Sara")) == 0, "an own message must not come back as a copy"


async def test_the_largest_photo_size_is_sent(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.telegram.files |= {"small": b"small", "large": b"large"}
    photo = [
        {"file_id": "small", "width": 90, "height": 60, "file_size": 5},
        {"file_id": "large", "width": 900, "height": 600, "file_size": 5},
    ]
    world.telegram.feed(message=world.telegram.message(topic, photo=photo))
    await eventually(lambda: len(world.bale.sends) == 1)
    sent, ext = last_sent(world, SARA)
    assert world.bale.files[sent.media.file_id] == b"large"
    assert (ext.sub(1).int(1), ext.sub(1).int(2)) == (900, 600)


async def test_file_over_the_bot_limit_is_refused_at_once(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    file = {"file_id": "f1", "file_size": DOWNLOAD_LIMIT + 1}
    world.telegram.feed(message=world.telegram.message(topic, document=file))
    note = (await eventually(world.telegram.notes))[0]
    assert "20 MB" in note.text and world.bale.sends == []


async def test_file_telegram_does_not_hand_over_fails_visibly(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    file = {"file_id": "missing", "file_size": 9}
    world.telegram.feed(message=world.telegram.message(topic, document=file, caption="cv"))
    await eventually(lambda: any("❌" in note.text for note in world.telegram.notes()))
    assert world.bale.sends == []


async def test_owner_media_waits_for_bale(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    await world.bale.go_down()
    await eventually(lambda: not world.user.online)
    world.telegram.files["f1"] = body("out")
    file = {"file_id": "f1", "file_size": 9, "file_name": "cv.pdf"}
    message = world.telegram.message(topic, document=file)
    world.telegram.feed(message=message)
    sent = message["message_id"]
    await eventually(lambda: world.store.outgoing_by_telegram(sent).note_id)
    await world.stop()
    world.bale.down = False
    await world.start()
    await eventually(lambda: world.telegram.reactions.get(message["message_id"]) == "👍")
    await eventually(lambda: not world.telegram.notes())
    assert len(world.bale.sends) == 1


async def test_start_removes_only_its_own_leftovers(world):
    media = world.dir / "media"
    media.mkdir()
    for name in ("in-1-5", "out-3", "holiday.jpg"):
        (media / name).write_bytes(b"x")
    await world.start()
    assert [p.name for p in media.iterdir()] == ["holiday.jpg"]


async def test_lost_answer_after_a_photo_does_not_send_it_twice(world):
    await world.start()
    topic = await world.sync(SARA, "Sara")
    world.bale.lose_answers = 1
    world.telegram.files["f1"] = body("out")
    photo = [{"file_id": "f1", "width": 9, "height": 9, "file_size": 9}]
    message = world.telegram.message(topic, photo=photo)
    world.telegram.feed(message=message)
    await eventually(lambda: world.telegram.reactions.get(message["message_id"]) == "👍")
    await world.quiet()
    assert len(world.bale.sends) == 1
