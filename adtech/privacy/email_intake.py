"""Synthetic mailbox exports, and the intake that turns them into messages to de-identify.

The generator writes an Enron-style maildir: one RFC 822 file per copy of a message, in the
sender's sent folder and in every recipient's inbox, with replies quoting everything before them.
It also returns the PII it wrote into each message's own text, which the demo scores detection on.
Every name is fictional, every address is on a reserved example domain and every phone number is in
the 555-01xx block set aside for fiction.
"""

from __future__ import annotations

import hashlib
import random
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from email import message_from_bytes, policy
from email.headerregistry import Address
from email.message import EmailMessage
from email.utils import format_datetime
from pathlib import Path
from string import Formatter

FIRST = (
    "Alice",
    "Robert",
    "Maria",
    "Daniel",
    "Priya",
    "Tomasz",
    "Elena",
    "Kwame",
    "Sofia",
    "Lucas",
    "Hannah",
    "Mateo",
    "Ingrid",
    "Omar",
    "Chloe",
    "Viktor",
    "Amara",
    "Jonas",
    "Leila",
    "Samuel",
    "Nadia",
    "Felix",
    "Yuki",
    "Arjun",
    "Freya",
    "Diego",
    "Zara",
    "Henrik",
)
LAST = (
    "Johnson",
    "Okafor",
    "Lindqvist",
    "Moreau",
    "Novak",
    "Fernandes",
    "Tanaka",
    "Brennan",
    "Kowalski",
    "Haddad",
    "Petrov",
    "Alvarez",
    "Fischer",
    "Mensah",
    "Rossi",
    "Nakamura",
    "Dubois",
    "Sato",
    "Keller",
    "Varga",
    "Osei",
    "Larsen",
    "Quinn",
    "Mehta",
    "Costa",
    "Weber",
    "Ivanova",
    "Hughes",
)
INTERNAL_DOMAIN = "example.com"
EXTERNAL_DOMAINS = ("example.org", "example.net")
PHONE_FORMATS = ("+1 202-555-{n:04d}", "(202) 555-{n:04d}", "202.555.{n:04d}")
START = datetime(2026, 9, 1, 8, 0, tzinfo=UTC)

SUBJECTS = (
    "Q3 budget review",
    "Vendor contract",
    "Audit preparation",
    "Campaign invoices",
    "Hiring plan",
    "Office move",
    "Forecast update",
    "Board deck",
)
GREETINGS = ("Hi {first},", "Hello {first},", "{first} -")
MENTIONS = (
    "Can you send the Q3 numbers to {name} ({email}) before Friday?",
    "{name} will join the call; if the bridge fails, reach {first} at {phone}.",
    "Please loop in {first} from their finance team before we sign anything.",
    "The vendor contract now sits with {name}, direct line {phone}.",
    "I spoke with {first} this morning and the invoice is approved.",
    "Copying {email} so the auditors have the thread.",
)
FILLER = (
    "I left the draft in the shared folder, let me know if it does not open.",
    "The review moved to Thursday at 10:00.",
    "Numbers look fine on my side, only the travel line is over.",
    "Let's keep the scope as agreed and revisit after the audit.",
    "The latest version has your comments addressed.",
)
SIGNATURES = ("Thanks,\n{first}", "Best regards,\n{name}\n{phone}", "-- {lower}")
# Sent to several people one by one: near-duplicates in separate threads, which a split by
# thread alone puts on both sides.
BROADCASTS = (
    (
        "Planning offsite",
        "The planning offsite is confirmed for the second week of November at the Lisbon office. "
        "Travel requests go through {name} ({email}) by Friday, and anything urgent can go to {phone}. "
        "Please bring the draft budget for your team, the list of open hires and one slide on the "
        "risks you see for next quarter. Agenda and room details will follow next week.",
    ),
    (
        "Security training",
        "Annual security training is due by the end of the month. The course takes about forty "
        "minutes and covers phishing, password managers and how to report a lost laptop. If the link "
        "does not work for you, {name} from the vendor can reset your access at {email} or {phone}. "
        "Completion is tracked and reported to the audit committee.",
    ),
    (
        "New expense policy",
        "From next month travel and client entertainment go through the new expense policy. Receipts "
        "above fifty dollars need a photo in the app within seven days, and hotel bookings above the "
        "city cap need approval from your budget owner first. Questions about the rollout go to "
        "{name} at {email}. The full policy is in the handbook under finance.",
    ),
)
NOTIFICATION = (
    "Expense report approved",
    "Your expense report for October has been approved and will be paid with the next "
    "payroll run. No action is needed.",
)
SYSTEM_SENDER = ("", "noreply@example.com")

QUOTE_START = re.compile(r"^(-{2,}\s*Original Message\s*-{2,}|On .+ wrote:)$", re.IGNORECASE)


@dataclass(frozen=True)
class Person:
    first: str
    last: str
    domain: str
    line: int  # the last four digits, inside the fictional 555-01xx block

    @property
    def name(self) -> str:
        return f"{self.first} {self.last}"

    @property
    def email(self) -> str:
        return f"{self.first}.{self.last}@{self.domain}".lower()

    @property
    def address(self) -> tuple[str, str]:
        return self.name, self.email


@dataclass
class Mailbox:
    files: dict[str, bytes]
    truth: dict[str, list[tuple[str, str]]]  # Message-ID -> (label, surface) in its own text
    people: list[Person]
    messages: int = 0


@dataclass(frozen=True)
class Message:
    message_id: str
    thread_id: str
    month: str
    sender: tuple[str, str]
    recipients: tuple[tuple[str, str], ...]
    subject: str
    body: str


class Quarantined(ValueError):
    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


@dataclass
class _Sent:
    message_id: str
    sender: tuple[str, str]
    to: list[tuple[str, str]]
    subject: str
    at: datetime
    body: str
    references: list[str] = field(default_factory=list)


def _fill(template: str, person: Person, rng: random.Random, truth: list) -> str:
    values = {
        "name": ("PERSON", person.name),
        "first": ("PERSON", person.first),
        "lower": ("PERSON", person.first.lower()),
        "email": ("EMAIL_ADDRESS", person.email),
        "phone": ("PHONE_NUMBER", rng.choice(PHONE_FORMATS).format(n=person.line)),
    }
    used = {name for _, name, _, _ in Formatter().parse(template) if name}
    truth.extend(values[name] for name in sorted(used))
    return template.format(**{name: values[name][1] for name in used})


def _quote(previous: _Sent, outlook: bool) -> str:
    if outlook:
        return (
            "\n\n-----Original Message-----\n"
            f"From: {previous.sender[0]}\n"
            f"Sent: {previous.at:%A, %B %d, %Y %I:%M %p}\n"
            f"To: {'; '.join(name for name, _ in previous.to)}\n"
            f"Subject: {previous.subject}\n\n{previous.body}"
        )
    quoted = "\n".join(f"> {line}" if line else ">" for line in previous.body.splitlines())
    return f"\n\nOn {format_datetime(previous.at)}, {previous.sender[0]} <{previous.sender[1]}> wrote:\n{quoted}"


def _render(sent: _Sent, html: bool = False) -> bytes:
    def header(people):
        return ", ".join(str(Address(name, addr_spec=addr)) for name, addr in people)

    msg = EmailMessage()
    msg["Message-ID"] = sent.message_id
    msg["Date"] = format_datetime(sent.at)
    msg["From"] = header([sent.sender])
    msg["To"] = header(sent.to[:1])
    if len(sent.to) > 1:
        msg["Cc"] = header(sent.to[1:])
    if sent.references:
        msg["In-Reply-To"] = sent.references[-1]
        msg["References"] = " ".join(sent.references)
    msg["Subject"] = sent.subject
    if html:
        msg.set_content(f"<html><body><p>{sent.body}</p></body></html>", subtype="html")
    else:
        msg.set_content(sent.body)
    return msg.as_bytes()


def mailbox(seed: int = 5, threads: int = 80, internal: int = 16, external: int = 12) -> Mailbox:
    rng = random.Random(seed)
    firsts, lasts = rng.sample(FIRST, internal + external), rng.sample(LAST, internal + external)
    lines = rng.sample(range(100, 200), internal + external)
    people = [
        Person(first, last, INTERNAL_DOMAIN if i < internal else rng.choice(EXTERNAL_DOMAINS), n)
        for i, (first, last, n) in enumerate(zip(firsts, lasts, lines, strict=True))
    ]
    staff = people[:internal]
    box = Mailbox({}, {}, people)
    counters: dict[str, int] = {}

    def deliver(sent: _Sent, truth: list, html: bool = False) -> None:
        raw = _render(sent, html)
        box.truth[sent.message_id] = truth
        box.messages += 1
        folders = [f"{addr.split('@')[0]}/inbox" for _, addr in sent.to]
        if sent.sender[0]:
            folders.insert(0, f"{sent.sender[1].split('@')[0]}/sent_items")
        for folder in folders:
            counters[folder] = counters.get(folder, 0) + 1
            box.files[f"maildir/{folder}/{counters[folder]}."] = raw

    def message_id(domain: str) -> str:
        return f"<{rng.getrandbits(64):016x}.{box.messages}@{domain}>"

    def compose(sender: Person, recipients: list[Person]) -> tuple[str, list]:
        truth: list = []
        others = [p for p in people if p not in recipients and p != sender]
        lines = [
            _fill(rng.choice(MENTIONS), rng.choice(others), rng, truth) if rng.random() < 0.6 else rng.choice(FILLER)
            for _ in range(rng.randint(1, 3))
        ]
        body = "\n\n".join(
            [
                _fill(rng.choice(GREETINGS), recipients[0], rng, truth),
                " ".join(lines),
                _fill(rng.choice(SIGNATURES), sender, rng, truth),
            ]
        )
        return body, truth

    for _ in range(threads):
        participants = rng.sample(staff, rng.randint(2, 4))
        subject, outlook = rng.choice(SUBJECTS), rng.random() < 0.5
        at = START + timedelta(hours=rng.randint(0, 24 * 90))
        sender, previous = participants[0], None
        for _ in range(rng.randint(1, 5)):
            to = [p for p in participants if p != sender]
            body, truth = compose(sender, to)
            sent = _Sent(
                message_id(sender.domain),
                sender.address,
                [p.address for p in to],
                subject if previous is None else f"RE: {subject}",
                at,
                body,
            )
            if previous is not None:
                sent.body += _quote(previous, outlook)
                sent.references = previous.references + [previous.message_id]
            deliver(sent, truth)
            previous, at = sent, at + timedelta(hours=rng.randint(1, 30))
            sender = rng.choice([p for p in participants if p != sender])

    for subject, text in BROADCASTS:
        sender, contact = rng.choice(staff), rng.choice(people[internal:])
        shared: list = []
        paragraph = _fill(text, contact, rng, shared)
        at = START + timedelta(hours=rng.randint(0, 24 * 90))
        for recipient in rng.sample([p for p in staff if p != sender], rng.randint(4, 5)):
            truth = list(shared)
            greeting = _fill("Hi {first},", recipient, rng, truth)
            signature = _fill("Best regards,\n{name}", sender, rng, truth)
            deliver(
                _Sent(
                    message_id(sender.domain),
                    sender.address,
                    [recipient.address],
                    subject,
                    at,
                    f"{greeting}\n\n{paragraph}\n\n{signature}",
                ),
                truth,
            )

    for recipient in rng.sample(staff, 6):
        at = START + timedelta(hours=rng.randint(0, 24 * 90))
        deliver(
            _Sent(
                message_id(INTERNAL_DOMAIN), SYSTEM_SENDER, [recipient.address], NOTIFICATION[0], at, NOTIFICATION[1]
            ),
            [],
        )

    newsletter = _Sent(
        message_id("example.org"),
        ("", "news@example.org"),
        [staff[0].address],
        "Industry digest",
        START,
        "This week in procurement.",
    )
    deliver(newsletter, [], html=True)
    box.files["maildir/desktop.ini"] = b"[.ShellClassInfo]\r\nIconResource=imageres.dll,-3\r\n"
    return box


def strip_quoted(body: str) -> str:
    kept = []
    for line in body.splitlines():
        if QUOTE_START.match(line.strip()):
            break
        if not line.startswith(">"):
            kept.append(line)
    return "\n".join(kept).strip()


def parse(raw: bytes) -> Message:
    msg = message_from_bytes(raw, policy=policy.default)
    if not msg["Message-ID"] or not msg["From"]:
        raise Quarantined("missing_headers")
    part = msg.get_body(preferencelist=("plain",))
    if part is None:
        raise Quarantined("no_plain_text_part")

    def people(name: str) -> tuple[tuple[str, str], ...]:
        header = msg[name]
        return tuple((a.display_name, a.addr_spec.lower()) for a in header.addresses) if header else ()

    message_id = str(msg["Message-ID"]).strip()
    references = str(msg["References"] or msg["In-Reply-To"] or message_id).split()
    date = msg["Date"].datetime if msg["Date"] else None
    return Message(
        message_id,
        references[0],
        f"{date:%Y-%m}" if date else "",
        people("From")[0],
        people("To") + people("Cc"),
        str(msg["Subject"] or ""),
        strip_quoted(part.get_content()),
    )


def load_mailbox(root: Path) -> tuple[list[Message], dict]:
    unique: dict[str, Message] = {}
    copies = files = 0
    quarantine = []
    for path in sorted(p for p in root.rglob("*") if p.is_file()):
        files += 1
        raw = path.read_bytes()
        try:
            message = parse(raw)
            if unique.setdefault(message.message_id, message) != message:
                raise Quarantined("conflicting_copy")
        except Quarantined as exc:
            # Mailbox paths name their owners, so the manifest identifies a file by its hash.
            quarantine.append({"sha256": hashlib.sha256(raw).hexdigest(), "reason": exc.reason})
            continue
        copies += unique[message.message_id] is not message
    return list(unique.values()), {
        "files": files,
        "unique_messages": len(unique),
        "duplicate_copies": copies,
        "quarantine": quarantine,
    }
