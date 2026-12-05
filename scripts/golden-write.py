#!/usr/bin/env python3
"""The golden write's programs and its coverage report, for scripts/golden-read.sh.

    golden-write.py programs <database> <programs.json>
    golden-write.py coverage <database> <scenarios expected dir> <written.jsonl> [<written.jsonl> ...]

`programs` reads a copy of the app database (read only, before either side migrates it) and writes the write
programs oracle/adapters/golden-write.mjs describes, from what the app stored:

- pi.agent: each distinct life of a stored `pi.agent` document, replayed as one `configure()` per stored revision
  with the fields that revision set or cleared, so the fields are set in the order the app set them. Fields newer
  than the pin and its patches (`AGENT_FIELDS_AFTER_PIN`, none since d1-patch-4) are left out and counted.
- pi.usage: each stored usage of both buckets recorded with `recordUsage()` into a fresh key, which copies it, then
  recorded again, which adds it.
- entries: every entry of a kind and key layout not seen before, and a sample of the rest, appended again with
  `tx.appendEntry()` from its draft (the record without `id`, `conversationId` and `byTaskId`; a `head` equal to the
  entry's ID is `"self"`), in a commit scoped to the task that appended it, if one did.

`coverage` lists the key layouts (the keys of one object, in order, at one path of a document value or an entry
record) the app stored that no run compares byte for byte: neither a scenario TypeScript recorded
(fixtures/scenarios/expected, which the scenarios' `harness` check compares with Rust's run byte for byte) nor the
golden write's TypeScript output. Objects whose keys are data (usage per model or tool, code mode store values) are
left out.
"""

import glob
import itertools
import json
import random
import sqlite3
import sys
from collections import Counter, defaultdict

# Fields of `AgentState` that neither the pin nor a patch of patches/series can set with `configure()`. Empty since
# d1-patch-4 carried `cacheRetention` (patches/README.md, "4. cache-retention").
AGENT_FIELDS_AFTER_PIN = set()
ENTRY_SAMPLE = 400
ENTRY_MAX_BYTES = 200_000

# Paths whose objects are keyed by data, not by fields.
DATA_KEYED = {
    "pi.usage": {"$.models", "$.tools"},
    "pi.codemode.store": {"$.values"},
    "pi.agent": {"$.compaction.modelOverrides"},
}


def connect(database):
    return sqlite3.connect(f"file:{database}?mode=ro", uri=True)


def kind_of(text):
    # Before schema v3 the indexed kind is a JSON literal.
    return json.loads(text) if text.startswith('"') else text


def agent_lives(db):
    """Each pi.agent document's stored values in seq order."""
    lives = defaultdict(list)
    query = (
        "SELECT r.document_id, r.content FROM document_revisions r JOIN documents d ON d.id = r.document_id "
        "WHERE d.kind IN ('pi.agent', '\"pi.agent\"') AND r.kind = 'base' ORDER BY r.document_id, r.seq"
    )
    for document, content in db.execute(query):
        lives[document].append(json.loads(content))
    return lives


def agent_programs(db, dropped):
    lives = {}
    for values in agent_lives(db).values():
        changes = []
        previous = {}
        for value in values:
            for key in AGENT_FIELDS_AFTER_PIN & value.keys():
                dropped[f"pi.agent {key}"] += 1
            value = {key: item for key, item in value.items() if key not in AGENT_FIELDS_AFTER_PIN}
            change = {key: item for key, item in value.items() if previous.get(key) != item or key not in previous}
            change.update({key: None for key in previous if key not in value})
            if change:
                changes.append(change)
            previous = value
        text = json.dumps(changes)
        lives.setdefault(text, changes)
    lives = list(lives.values())
    steps = [[{"conversation": {}} for _ in lives]]
    for index, changes in enumerate(lives):
        steps.extend([{"configure": change, "c": index}] for change in changes)
    print(f"golden-write: {len(lives)} distinct pi.agent lives, {len(steps) - 1} configure commits")
    return {"name": "app pi.agent", "steps": steps}


def usage_programs(db):
    query = (
        "SELECT r.content FROM document_revisions r JOIN documents d ON d.id = r.document_id "
        "WHERE d.kind IN ('pi.usage', '\"pi.usage\"') AND r.kind = 'base' ORDER BY r.document_id, r.seq"
    )
    records = []
    for (content,) in db.execute(query):
        value = json.loads(content)
        for bucket in ("models", "tools"):
            for key, usage in value.get(bucket, {}).items():
                records.append({"bucket": bucket, "key": f"{key}#{len(records)}", "usage": usage})
    first = [{"recordUsage": record, "c": 0} for record in records]
    print(f"golden-write: {len(records)} usages, each recorded twice")
    return {"name": "app pi.usage", "steps": [[{"conversation": {}}], first, first]}


def layout(value):
    """The key layouts of a JSON value: (path, keys) of every object, array items at `[]`."""
    out = set()

    def walk(value, path):
        if isinstance(value, dict):
            out.add((path, tuple(value)))
            for key, item in value.items():
                walk(item, f"{path}.{key}")
        elif isinstance(value, list):
            for item in value:
                walk(item, f"{path}[]")

    walk(value, "$")
    return frozenset(out)


def entry_programs(db):
    random.seed(1)
    seen = set()
    drafts = []
    total = Counter()
    sampled = Counter()
    query = "SELECT id, record FROM entries ORDER BY id"
    for id_, record in db.execute(query):
        if len(record) > ENTRY_MAX_BYTES:
            continue
        value = json.loads(record)
        kind = value.get("kind", "")
        if not kind.startswith("pi."):
            continue
        total[kind] += 1
        key = (kind, layout(value))
        new = key not in seen
        seen.add(key)
        if not new and random.random() * total[kind] > ENTRY_SAMPLE:
            continue
        sampled[kind] += 1
        draft = {name: item for name, item in value.items() if name not in ("id", "conversationId", "byTaskId")}
        if draft.get("head") == id_:
            draft["head"] = "self"
        drafts.append((value.get("byTaskId"), draft))
    for kind in sorted(total):
        print(f"golden-write: {sampled[kind]} of {total[kind]} {kind} entries")
    # An entry a task appended is appended again in a commit scoped to that task, which stamps its `byTaskId`.
    steps = [[{"conversation": {}}]]
    for task, group in itertools.groupby(drafts, key=lambda item: item[0]):
        group = [draft for _, draft in group]
        for start in range(0, len(group), 200):
            operations = [{"appendEntry": draft, "c": 0} for draft in group[start : start + 200]]
            steps.append(operations if task is None else {"taskId": task, "operations": operations})
    return {"name": "app entries", "steps": steps}


def programs(database, out):
    db = connect(database)
    dropped = Counter()
    result = [agent_programs(db, dropped), usage_programs(db), entry_programs(db)]
    for what, count in sorted(dropped.items()):
        print(f"golden-write: left out {count} values of {what}, newer than the pin")
    with open(out, "w") as file:
        json.dump(result, file)


def layouts(value, kind, out, path="$"):
    """Adds (kind, path, keys) for every object of `value`, skipping data-keyed objects' own keys."""
    if isinstance(value, dict):
        keyed = path in DATA_KEYED.get(kind, set())
        if not keyed:
            out.add((kind, path, tuple(value)))
        for key, item in value.items():
            layouts(item, kind, out, f"{path}.*" if keyed else f"{path}.{key}")
    elif isinstance(value, list):
        for item in value:
            layouts(item, kind, out, f"{path}[]")


def after_pin(key):
    """Whether a layout holds a field newer than the pin."""
    kind, path, keys = key
    return kind == "pi.agent" and path == "$" and bool(AGENT_FIELDS_AFTER_PIN & set(keys))


def coverage(database, expected, written):
    covered = set()
    for path in glob.glob(f"{expected}/*/dump.json"):
        dump = json.load(open(path))
        kinds = {row["id"]: row["record"]["$json"]["kind"] for row in dump["tables"]["documents"]["rows"]}
        for row in dump["tables"]["document_revisions"]["rows"]:
            if row["kind"] == "base":
                layouts(row["content"]["$json"], kinds[row["document_id"]], covered)
        for row in dump["tables"]["entries"]["rows"]:
            record = row["record"]["$json"]
            layouts(record, f"entry {record['kind']}", covered)
    # Every base a scenario stored, also the ones a later commit replaced.
    for path in glob.glob(f"{expected}/*/commits.jsonl"):
        kinds = {}
        for line in open(path):
            for write in json.loads(line)["writes"]:
                if write["type"] == "document.create":
                    kinds[write["record"]["id"]] = write["record"]["kind"]
                    write_id = write["record"]["id"]
                elif write["type"] == "document.copy":
                    kinds[write["record"]["id"]] = write["record"]["kind"]
                    continue
                elif write["type"] == "document.change":
                    write_id = write["id"]
                else:
                    continue
                if write["content"]["kind"] == "base":
                    layouts(write["content"]["value"], kinds[write_id], covered)
    for path in written:
        kinds = {}
        for line in open(path):
            row = json.loads(line)
            if row["table"] == "documents":
                kinds[row["id"]] = json.loads(row["record"])["kind"]
            elif row["table"] == "document_revisions" and row["kind"] == "base":
                layouts(json.loads(row["content"]), kinds[row["documentId"]], covered)
            elif row["table"] == "entries":
                record = json.loads(row["record"])
                layouts(record, f"entry {record['kind']}", covered)

    db = connect(database)
    stored = Counter()
    query = (
        "SELECT d.kind, r.content FROM document_revisions r JOIN documents d ON d.id = r.document_id "
        "WHERE r.kind = 'base'"
    )
    for kind, content in db.execute(query):
        kind = kind_of(kind)
        if kind.startswith("pi."):
            found = set()
            layouts(json.loads(content), kind, found)
            stored.update(found)
    for (record,) in db.execute("SELECT record FROM entries"):
        value = json.loads(record)
        if value.get("kind", "").startswith("pi."):
            found = set()
            layouts(value, f"entry {value['kind']}", found)
            stored.update(found)
    missing = sorted((key, count) for key, count in stored.items() if key not in covered)
    newer = [(key, count) for key, count in missing if after_pin(key)]
    missing = [(key, count) for key, count in missing if not after_pin(key)]
    print(
        f"golden-write: coverage: {len(stored) - len(missing) - len(newer)} of {len(stored)} key layouts the app "
        "stored are compared byte for byte by a scenario or the golden write"
    )
    if newer:
        fields = ", ".join(sorted(AGENT_FIELDS_AFTER_PIN))
        print(f"golden-write: {len(newer)} layouts hold fields newer than the pin ({fields}), which the pin cannot write")
    if missing:
        print("golden-write: no run compares these layouts:")
    for (kind, path, keys), count in missing:
        print(f"- {kind} {path}: {list(keys)} ({count} stored)")


def main():
    match sys.argv[1:]:
        case ["programs", database, out]:
            programs(database, out)
        case ["coverage", database, expected, *written] if written:
            coverage(database, expected, written)
        case _:
            print(__doc__)
            sys.exit(2)


if __name__ == "__main__":
    main()
