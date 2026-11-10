# Handoff: check `relationship_type` against the connection field's owner

You are a Claude Code agent working in `ac-dev/knack-mcp-v2`. Your job is to make
`knack_create_view` and `knack_update_view` catch a wrong `relationship_type` in a view's
`source`, so every app that uses this server gets the fix, not just one repo's skill.

## The problem

A view that shows records "connected to this page's record" has a source like this:

```json
{ "object": "object_6", "connection_key": "field_750",
  "relationship_type": "foreign", "parent_source": null, "criteria": {...}, "sort": [...] }
```

`relationship_type` follows which object owns the `connection_key` field:

- `"foreign"`: the field is on the view's own object (`source.object`).
- `"local"`: the field is on the other object.

The server already knows this rule. It is in the guidance in `src/lib/view-templates.ts`
(about line 1105: "the split was clean across all 102 connected sources") and in the
warning text in `sourceWarnings` (`src/lib/view-payload-checks.ts:451`). But nothing
checks the **value**:

- `sourceWarnings` only warns when `relationship_type` is missing.
- `buildViewSource` only throws when one of the pair is missing.
- Knack does not validate it either (`view-templates.ts` about line 1113 records this).

So a wrong value saves, the render check passes (`renderCheck.renders: true`), and the
view quietly shows no rows.

## The real case that hit this (Spot, 2026-10-20)

- `view_2721` "Guest Act Reviews" on `scene_1323`, a modal child page of Event Programmes.
- `source.object` was `object_6` (Guest Act Bookings), and `connection_key` was `field_750`
  "Event Programme Conx".
- `field_750` lives on **`object_6`** (has one `object_53`, and `object_53` belongs to
  many bookings), so the right value is `"foreign"`.
- It was sent as `"local"`. Knack accepted it, the render check passed, and the table
  showed "No guest act reviews for this programme" even though the programme's count
  field said 13.
- Changing the value to `"foreign"` fixed it. Nothing else changed.
- The snapshot of the fix is at
  `KnackApps/Spot/schema/snapshots/2026-10-20T14-59-35-907Z-update_view-view_2721-5.json`.

## What to build

1. **A check that compares the value with the field's owner.** For a source with
   `connection_key` and `relationship_type`:
    - Look up which object owns the field, using the app metadata the server already
      caches (`src/lib/metadata.ts`).
    - Owner equals `source.object` → expect `"foreign"`.
    - Owner is another object → expect `"local"`.
    - The field is on neither object, or isn't a connection field → that is its own
      problem; report it.
2. **Refuse the call when they disagree. Don't just warn.** Knack gives no signal and the
   result is an empty view, so this should be a refusal like the others in
   `view-payload-checks.ts`: a `{ error, message }` shape and "Nothing was sent.". Use an
   error code like `RELATIONSHIP_TYPE_MISMATCH`. The message should name the field, the
   object that owns it, `source.object`, and the value it should be.
3. **Wire it into both paths:**
    - `knack_update_view`: `checkViewUpdates` in `src/tools/view-mutations.ts` (about line
      298). It is synchronous today and has no metadata. Either pass the app's objects in,
      or run the check in the async caller once metadata is loaded. Only check when
      `patch.source` is present.
    - `knack_create_view` and `buildViewSource` in `src/lib/view-templates.ts` (about line
      940).
    - `knack_copy_view` and the view repoint plan (`src/tools/views.ts` about line 960).
      These already say "recompute it rather than copying it". Where the server can
      compute the value, check it there too.
4. **Optional, if it's cheap:** a read-only audit that lists existing views whose
   `relationship_type` disagrees with the field's owner. Wrong views already in apps are
   silent too.

## Edge cases to keep in mind

- `parent_source` that isn't null (a hop through another record). The 102-source sample
  says every `parent_source` sat beside `"foreign"`, but it was measured on
  `connection_key`. Check against `source.object` only. Don't extend the rule to
  `parent_source` without evidence.
- `authenticated_user: true` can sit beside a connection. It doesn't change the rule.
- A connection from an object to itself, where the owner and `source.object` are the same
  object. Work out what the Builder writes before refusing it; if you can't confirm,
  warn rather than refuse.
- Search views keep their source in the same place. Check that the path covers them.

## Tests

Follow the existing patterns in `src/lib/view-payload-checks.test.ts` and
`src/tools/view-mutations.test.ts` (unit tests against a fake Knack):

- Field on the view's object with `"foreign"`: passes.
- Field on the view's object with `"local"`: refused, and nothing is sent. This is the
  Spot `view_2721` case.
- Field on the other object with `"local"`: passes.
- Field on the other object with `"foreign"`: refused.
- `connection_key` not a connection field, or not found: reported clearly.

Then run the repo's lint and test scripts (see `package.json`).

## Before you start

- **This repo had uncommitted work in progress when this note was written:**
    - `metadata.ts`
    - `view-payload-checks.ts`
    - `view-mutations.ts`
    - their tests
    - `types.ts`
    - `README.md`
    - `FEATURES.html`
    - `docs/HANDOFF-column-edit-rules-and-search-views.md`

    Run `git status` first. Don't overwrite or commit someone else's changes. Ask the user
    how to proceed: wait, or branch from that work.

- Work on a new branch. Don't commit to `main`.
- Update the README and `docs/FEATURES.html` where view-source checks are described.
- Open a PR for review. Don't merge it yourself.
