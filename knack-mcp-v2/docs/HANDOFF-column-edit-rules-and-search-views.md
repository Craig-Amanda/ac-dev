# Handover: column inline-edit rules (`edit_rules`) and search views

Found on 16 Oct 2026 while adding "stamp Last Updated / Last Updated By" rules
to the Cat 1–4 price columns on Spot's `view_1054` (a **search** view, scene
`scene_456`, object `object_30`). It took a 19 KB hand-built
`knack_update_view` patch and a second fix-up publish. Two gaps in the MCP
caused that.

## Background: what Knack actually stores

Live raw shape from the public app schema
(`GET https://eu-api.knack.com/v1/applications/<app id>`), `view_1054`:

- **Search view columns are in `view.results.columns`.** Top-level
  `view.columns` is `[]`. `view.results` also holds `type: "table"`,
  `source`, `label_format`.
- Search-results columns look exactly like table-view columns (same keys:
  `field`, `rules`, `width`, `header`, `ignore_edit`, `link_*`, …).
- **Inline-edit record rules sit on the column as `column.edit_rules[]`**,
  separate from display rules (`column.rules[]`). A builder-made example (the
  Blurb column):

    ```json
    {
        "key": "4",
        "action": "record",
        "values": [
            {
                "type": "current_date",
                "field": "field_429",
                "input": "",
                "value": {
                    "date": "",
                    "time": null,
                    "am_pm": "Invalid date",
                    "hours": null,
                    "all_day": false,
                    "minutes": null
                },
                "connection_field": ""
            },
            {
                "type": "user",
                "field": "field_430",
                "input": "",
                "value": [],
                "connection_field": ""
            }
        ],
        "criteria": [
            { "field": "field_376", "value": "", "operator": "has changed" }
        ],
        "connection": "object_4.field_402"
    }
    ```

- **`edit_rules` keys are unique across the whole view, not per column.** On
  `view_1054` the builder had numbered them 1–2 (Duration column), 3 (Rain
  Friendly), 4 (Blurb). I first gave all four new rules key `"1"`: Knack
  accepted it (HTTP 200), the public schema had the rules, and the live app
  ran them, **but the builder didn't show the rules on those columns**.
  Renumbering to 5–8 fixed it immediately.
    - Unverified: whether display-rule keys (`column.rules[].key`) share this
      namespace or need the same uniqueness. On `view_1054` they clearly don't
      share it (display keys 1, 2, 6, 7, 9, 10, 13, 14, 30, 31, 33, 36–38 overlap
      edit-rule keys and show fine), so treat it as an `edit_rules`-only rule
      unless measured otherwise.

## Gap 1: no checks or tooling for column `edit_rules`

Current state (`src/` at `36f65ad`):

- Nothing in the mutation tools knows `edit_rules`. The only mention is
  `src/lib/view-references.ts` (reference scanning of the `connection`
  value).
- `nestedRuleRefusal` (`src/lib/view-payload-checks.ts`) only checks
  `submit_rules` / `record_rules`, not `edit_rules`.
- `knack_add_view_rules` / `knack_edit_view_rules` only handle view-level
  `rules.records|submits|fields|emails` (forms), not column `edit_rules`.

Suggested changes:

1. **Duplicate-key guard in `knack_update_view`** (the cheap, high-value one):
   after merging the patch, collect every `edit_rules[].key` across the
   view's columns (both `columns[]` and `results.columns[]`). If any key
   repeats, either refuse with a clear message or (better) renumber the
   _new_ rules from max + 1 and report it as a correction, like
   `normaliseLinkColumns` does. Keys that are already live should keep
   their numbers.
2. **Value checks for `edit_rules`**: run the same checks
   `recordRuleValueRefusal` does for `record_rules` (extend
   `nestedRuleRefusal` to walk `edit_rules` too).
3. **(Optional) a tool to add or replace column inline-edit rules**, e.g.
   extend `knack_add_view_rules` with a `columnEditRules` input: `{ fieldKey,
rules[] }`. It would read the live view, find the column (table or search
   results), pick the next free key, and send the whole merged view. That
   would have turned this job into one small call instead of a 19 KB patch.

## Gap 2: search views' `results` aren't handled

- `knack_update_view`'s patch checks (`src/tools/view-mutations.ts` around
  line 320) look only at `patch.columns`. A search view's columns arrive as
  `patch.results.columns`, so **link-column normalising and nested-rule
  checks are silently skipped** for search views.
- `knack_add_view_columns` and the link-column tools refuse search views:
  "search's raw column shape is unmeasured here" (`view-mutations.ts`
  ~766, ~913, ~1221). It has now been measured (see Background): it's a
  table column array under `results.columns`.
- `knack_update_view` replaces top-level properties whole, so a one-column
  change to a search view means re-sending all of `results`.

Suggested changes:

1. Make the `knack_update_view` checks look at `patch.results.columns` as
   well as `patch.columns` (link normalising, nested-rule refusal, and the
   duplicate `edit_rules` key guard from Gap 1).
2. Let `knack_add_view_columns` / `knack_add_page_link_column` accept search
   views by treating `results.columns` as the table column array, and
   re-sending the full `results` object.
3. Check that `knack_get_view` with detail `summary` / `fields` reports a
   search view's result columns, rather than reading the empty top-level
   `columns`.

## Testing

- Spot is live (no test app). For a read-only check, `view_1054` in the
  public schema is a good fixture: a search view with `edit_rules` on seven
  columns (keys 1–8).
- Add a unit fixture built from that shape: a duplicate `edit_rules` key in
  `results.columns` should be caught or renumbered.
- Follow the repo's own test conventions (`TESTING.md`).
