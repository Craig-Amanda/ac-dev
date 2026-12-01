import { asRecord, describeError } from './util.js';
import { type CachedField, type CachedSchema } from '../types.js';

export type FieldPayloadPreflight = {
    payload: Record<string, unknown> | null;
    errors: string[];
};

/**
 * Parse a JSON object supplied to a field mutation tool without allowing arrays or primitives.
 *
 * @param value JSON text supplied by the MCP client.
 * @param label Input name used in validation feedback.
 * @returns The parsed object or a user-actionable validation error.
 */
export function parseJsonObjectInput(
    value: string,
    label: string,
): FieldPayloadPreflight {
    try {
        const payload = asRecord(JSON.parse(value));
        return payload
            ? { payload, errors: [] }
            : { payload: null, errors: [`${label} must be a JSON object.`] };
    } catch (error) {
        return {
            payload: null,
            errors: [`${label} must be valid JSON: ${describeError(error)}`],
        };
    }
}

/**
 * Check the minimum field payload contract locally before making a Builder API request.
 * Advanced Knack format settings remain pass-through so the MCP does not reject valid settings
 * that are not represented in its cached schema.
 *
 * @param payload Candidate field definition.
 * @param requireIdentity Whether both name and type are required, as they are for field creation.
 * @returns Validation errors. An empty array means the payload is safe to send to Knack.
 */
export function validateFieldPayload(
    payload: Record<string, unknown>,
    requireIdentity: boolean,
): string[] {
    const errors: string[] = [];
    const hasName = Object.hasOwn(payload, 'name');
    const hasType = Object.hasOwn(payload, 'type');

    if (requireIdentity && !hasName) errors.push('Field name is required.');
    if (requireIdentity && !hasType) errors.push('Field type is required.');
    if (hasName && (typeof payload.name !== 'string' || !payload.name.trim())) {
        errors.push('Field name must be a non-empty string.');
    }
    if (hasType && (typeof payload.type !== 'string' || !payload.type.trim())) {
        errors.push('Field type must be a non-empty string.');
    }

    for (const property of ['format', 'relationship']) {
        if (
            Object.hasOwn(payload, property) &&
            asRecord(payload[property]) === null
        ) {
            errors.push(`${property} must be a JSON object when supplied.`);
        }
    }

    if (payload.type === 'connection') {
        const format = asRecord(payload.format);
        const relationship = asRecord(payload.relationship);
        const target = format?.object || relationship?.object;
        if (typeof target !== 'string' || !/^object_\d+$/i.test(target)) {
            errors.push(
                'Connection fields require format.object or relationship.object with an object key (for example object_12).',
            );
        }
    }

    return errors;
}

/**
 * The date in a stamp: dd/mm/yyyy, written since 23 November 2026, or the ISO
 * yyyy-mm-dd written before then. Both are read, so older stamps are still found.
 */
const STAMP_DATE = String.raw`(?:\d{2}/\d{2}/\d{4}|\d{4}-\d{2}-\d{2})`;

/**
 * KTL keywords only work when the whole keyword cluster trails the description — this is
 * a hard requirement of KTL's own parsing, not a style choice this codebase made up (see
 * the knack-mcp-v2 README's "Field description notes" section). A description can carry
 * several keywords in that trailing cluster (e.g. `_ktlHide`), and `_notes` is not
 * necessarily the last one among them — so this match is bounded to `_notes`'s own known
 * plain shape (`_notes=<name> on <date>`, written before 25 September; non-greedy
 * up to the date) rather than greedy to
 * end-of-string, so any keyword sitting after it in the cluster is left untouched instead
 * of being swallowed into the extracted/stripped tag.
 */
const KTL_NOTES_TAG_PATTERN = new RegExp(
    String.raw`_notes=(?!\[).+? on ${STAMP_DATE}`,
);
/**
 * A note in KTL's bracket form, `_notes=[any text]`: the only form written, since 25
 * September (asked for then, after a field ended up with a person's bracket note plus a
 * plain stamp beside it). A person's own text is kept, with the MCP's attribution inside
 * the brackets as ` | <name> on <date>`; a note with no text of its own is just
 * `_notes=[<name> on <date>]`. The plain form above is still recognised, so stamps
 * written before then are found, and rewritten in brackets on their next write.
 */
const KTL_BRACKET_NOTE_PATTERN = /_notes=\[[^\]]*\]/;
/**
 * The name in a note that is only a stamp (`_notes=[Amanda on 12/03/2025]`): one to
 * three words, the first capitalised, letters and `'’.-` only ("Amanda", "Sam Tabak",
 * "Test agent"). Without it, a person's own note that ends "… on 12/03/2025" ("Copied
 * from the old booking table on 12/03/2025") read as a stamp, and its words were dropped
 * on the next read or write. Every `notedBy` is checked against the same shape before it
 * is written, so a stamp this server writes always reads back as one. A capitalised
 * phrase of up to three words ("Moved from Bookings on 12/03/2025") still looks like a
 * stamp; nothing short of a marker in the note could tell the two apart. A stamp after
 * ` | ` is not held to this: the separator already marks it.
 */
const STAMP_NAME = String.raw`\p{Lu}[\p{L}'’.\-]*(?: [\p{L}'’.\-]+){0,2}`;
/**
 * An attribution at the end of a bracket note's text: ` | Amanda on 25/09/2026`. Any
 * name is accepted, so stamps written before the name rule ("Claude, requested by the
 * Spot dev team") are still found, kept and removable.
 */
const BRACKET_ATTRIBUTION_SUFFIX = new RegExp(
    String.raw` \| ([^|\]]+? on ${STAMP_DATE})$`,
);
/** A bracket note that is only an attribution: `_notes=[Amanda on 25/09/2026]`. */
const WHOLE_ATTRIBUTION = new RegExp(
    String.raw`^${STAMP_NAME} on ${STAMP_DATE}$`,
    'u',
);
const WHOLE_STAMP_NAME = new RegExp(String.raw`^${STAMP_NAME}$`, 'u');

/**
 * Whether `notedBy` can go in a stamp: one to three words, the first capitalised, letters
 * and `'’.-` only. Anything else would not be read back as a stamp.
 */
export function isStampName(notedBy: string): boolean {
    return WHOLE_STAMP_NAME.test(notedBy.trim());
}

/** The refusal for a `notedBy` that would not read back as a stamp. */
export const STAMP_NAME_ERROR =
    'notedBy must be a person\'s name: one to three words, the first capitalised, letters only (e.g. "Amanda", "Sam Tabak").';
/**
 * Every `_notes` keyword in either form, global so stripping removes all of them, not
 * just the first. A description should only ever carry one (this module always replaces
 * rather than stacks), but a stray extra one — e.g. from a manual edit in the builder
 * before this tool existed — must not survive a strip-then-append: without the `g` flag
 * `.replace()` only touches the first match, leaving old stamps behind as new ones pile
 * up alongside them. The bracket form is tried first, so a plain match never starts
 * inside one.
 */
const KTL_NOTES_TAG_GLOBAL_PATTERN = new RegExp(
    `${KTL_BRACKET_NOTE_PATTERN.source}|${KTL_NOTES_TAG_PATTERN.source}`,
    'g',
);

/** The day in UK form (dd/mm/yyyy), as it falls in London, where the app's people are. */
const UK_DATE = new Intl.DateTimeFormat('en-GB', {
    timeZone: 'Europe/London',
    day: '2-digit',
    month: '2-digit',
    year: 'numeric',
});

/** `<name> on dd/mm/yyyy`: who added a field's note and the day they added it. */
export function formatAttribution(
    notedBy: string,
    when: Date = new Date(),
): string {
    return `${notedBy} on ${UK_DATE.format(when)}`;
}

/** The inside of the description's bracket note, or null when it has none. */
function bracketNoteInner(description: string): string | null {
    const match = description.match(KTL_BRACKET_NOTE_PATTERN);
    return match ? match[0].slice('_notes=['.length, -1).trim() : null;
}

/**
 * The person's own words in a bracket note, without the attribution at its end (''
 * when the note is only an attribution); null when the description has no bracket note.
 */
function bracketNoteText(description: string): string | null {
    const inner = bracketNoteInner(description);
    if (inner === null) return null;
    if (WHOLE_ATTRIBUTION.test(inner)) return '';
    return inner.replace(BRACKET_ATTRIBUTION_SUFFIX, '').trim();
}

/** Who added the note and when (`Amanda on 25/09/2026`), from either form. */
function noteAttribution(description: string): string | null {
    const inner = bracketNoteInner(description);
    if (inner !== null) {
        if (WHOLE_ATTRIBUTION.test(inner)) return inner;
        return inner.match(BRACKET_ATTRIBUTION_SUFFIX)?.[1] ?? null;
    }
    return (
        description.match(KTL_NOTES_TAG_PATTERN)?.[0].slice('_notes='.length) ??
        null
    );
}

/**
 * A description with its `_notes` keyword (either form) removed, wherever it sits in
 * the trailing keyword cluster. Removing it can leave a gap between neighbouring
 * keywords (e.g. `_ktlHide` on one side, `_notes=...` on the other), so this also
 * collapses any resulting run of spaces rather than just trimming the end.
 */
export function stripKtlNoteTag(description: string): string {
    return description
        .replace(KTL_NOTES_TAG_GLOBAL_PATTERN, '')
        .replace(/ {2,}/g, ' ')
        .trim();
}

/**
 * A KTL keyword token: `_ktlHide`, `_mcp_nodata`, `_x=value`, `_x=[some words]`.
 * `_notes` is handled separately and never reaches this.
 */
const KEYWORD_TOKEN = String.raw`_[A-Za-z][\w-]*(?:=(?:\[[^\]]*\]|\S+))?`;
/** The run of keyword tokens that ends a description, after the words. */
const TRAILING_KEYWORDS = new RegExp(
    String.raw`(?:^|\s)(${KEYWORD_TOKEN}(?:\s+${KEYWORD_TOKEN})*)\s*$`,
);

/** A description without its `_notes`, split into its words and its trailing keywords. */
export function splitWordsAndKeywords(withoutNotes: string): {
    words: string;
    keywords: string;
} {
    const text = withoutNotes.trim();
    const match = text.match(TRAILING_KEYWORDS);
    if (!match || match.index === undefined)
        return { words: text, keywords: '' };
    return {
        words: text.slice(0, match.index).trim(),
        keywords: match[1],
    };
}

/** Bracket text cannot hold a closing bracket, so a bracket in the words becomes a parenthesis. */
const forBracketNote = (words: string) =>
    words.replace(/\[/g, '(').replace(/\]/g, ')');

const joinWords = (...parts: Array<string | null | undefined>) =>
    parts
        .map((part) => part?.trim())
        .filter(Boolean)
        .join(' ');

/**
 * One note holding the description and who wrote it: `_notes=[<words> | <name> on
 * <date>]`, then any other keywords. The words go inside the brackets so the whole
 * description reads in one place; a keyword such as `_ktlHide` stays outside them.
 */
function composeNote(
    words: string,
    attribution: string | null,
    keywords: string,
): string {
    const inner = [forBracketNote(words), attribution]
        .filter(Boolean)
        .join(' | ');
    return `_notes=[${inner}]${keywords ? ` ${keywords}` : ''}`;
}

/**
 * A description as plain text. The Builder's rich-text box saves HTML (`<p>` around a
 * paragraph, `<br />` between lines, `&nbsp;` for a space), so a keyword a person typed
 * there can arrive as `<p>_mcp_nodata</p>`. Tags become a space and the common entities are
 * decoded, so the words and keywords can be told apart the same way as in plain text.
 */
export function descriptionAsPlainText(description: string): string {
    return description
        .replace(/<br\s*\/?>|<\/p>\s*<p[^>]*>|<\/?(?:p|div|span)[^>]*>/gi, ' ')
        .replace(/<[^>]+>/g, '')
        .replace(/&nbsp;/gi, ' ')
        .replace(/&lt;/gi, '<')
        .replace(/&gt;/gi, '>')
        .replace(/&quot;/gi, '"')
        .replace(/&#0?39;/g, "'")
        .replace(/&amp;/gi, '&')
        .replace(/[ \t]{2,}/g, ' ')
        .trim();
}

/**
 * The words of a description, wherever they sit: inside its `_notes` brackets (the form
 * written since 30 September) or, on older fields, outside them, with any other keywords
 * and the attribution left out.
 */
export function readDescriptionText(rawDescription: string): string {
    const description = descriptionAsPlainText(rawDescription);
    return joinWords(
        splitWordsAndKeywords(stripKtlNoteTag(description)).words,
        bracketNoteText(description),
    );
}

/**
 * Attribute a description to whoever instructed it, leaving exactly one `_notes`
 * keyword that holds both the words and the attribution: `_notes=[<words> | <name> on
 * <date>]`. Words written outside a note (older fields, or plain text passed in) are
 * moved inside it; other trailing keywords (e.g. `_ktlHide`) follow it, so they still
 * form the trailing keyword cluster KTL requires. With no words at all the note is just
 * `_notes=[<name> on <date>]`. Use this when a note is being added for the first time, or
 * when the instructor has explicitly asked to re-attribute an existing one — see
 * preserveKtlNote for the default "who added it" behaviour on an ordinary content edit.
 *
 * @param description Human-authored description text (already trimmed, non-empty).
 * @param notedBy Human who instructed the change.
 * @param when Attribution timestamp; defaults to now.
 */
export function appendKtlNote(
    description: string,
    notedBy: string,
    when?: Date,
): string {
    const { words, keywords } = splitWordsAndKeywords(
        stripKtlNoteTag(description),
    );
    return composeNote(
        joinWords(words, bracketNoteText(description)),
        formatAttribution(notedBy, when),
        keywords,
    );
}

/**
 * The description as one `_notes=[<words>]` note with no `| <name> on <date>` stamp,
 * replacing any stamp it had. The stamp says who added the field and when; use this when
 * that is not known (notes added to an older field), rather than stamping whoever wrote
 * the note and today's date. With no words at all, only the other keywords are left.
 *
 * @param description Description text, possibly carrying a stamped note already.
 */
export function unstampedKtlNote(description: string): string {
    const { words, keywords } = splitWordsAndKeywords(
        stripKtlNoteTag(description),
    );
    const text = joinWords(words, bracketNoteText(description));
    return text ? composeNote(text, null, keywords) : keywords;
}

/**
 * Carry an existing `_notes` attribution forward onto new description text. `_notes`
 * records who *added* the note, not who last edited the field, so an ordinary content
 * edit must not change it — only appendKtlNote (an explicit restamp) does that.
 *
 * The new words replace the old ones and are written inside the brackets, whether the
 * new text has them inside a note of its own or plain. If the new text has no words (only
 * keywords), the stored words are kept. Either way the stored attribution stays, and a
 * plain stamp written before brackets were the rule comes back in brackets.
 *
 * @param newBody New description text.
 * @param existingDescription The field's current stored description (source of the note
 *   to preserve).
 * @returns `newBody` with one note, or just `newBody` if there was none.
 */
export function preserveKtlNote(
    newBody: string,
    existingDescription: string,
): string {
    const attribution = noteAttribution(existingDescription);
    const { words, keywords } = splitWordsAndKeywords(stripKtlNoteTag(newBody));
    const newWords = joinWords(words, bracketNoteText(newBody));
    const hadNote =
        attribution !== null || bracketNoteText(existingDescription) !== null;
    if (!hadNote) return stripKtlNoteTag(newBody);
    return composeNote(
        newWords || readDescriptionText(existingDescription),
        attribution,
        keywords,
    );
}

/**
 * Mirror a field's description into meta.description before it goes out over the wire.
 *
 * Knack's fields API does not reliably persist a bare top-level `description` on
 * create/update — verified in production use, where a top-level `description` silently
 * failed to stick and had to be resent under `meta.description` to actually take effect.
 * The runtime metadata endpoint (parseRuntimeSchema) already reads description from either
 * location, so writing to both keeps that read-side fallback correct while guaranteeing the
 * value actually persists. Mutates payload in place; a no-op when description isn't a string.
 *
 * @param payload Field create/update payload about to be sent to Knack.
 */
export function normalizeFieldDescriptionForWrite(
    payload: Record<string, unknown>,
): void {
    if (typeof payload.description !== 'string') return;
    const existingMeta = asRecord(payload.meta) || {};
    payload.meta = { ...existingMeta, description: payload.description };
}

/**
 * Attached to every successful schema-mutating response. Its presence under `cacheNote`
 * is also the signal the registry acts on: it drops the app's cached metadata after the
 * call, so the next read fetches the change (see registerTools). The metadata files
 * written to disk are not touched; knack_cache with `persistFiles` rewrites those.
 */
export const SCHEMA_CACHE_STALE_NOTE =
    "This app's cached schema was cleared after the change, so the next read fetches it fresh.";

/**
 * The same for scene/view-mutating responses and the scene/view cache.
 */
export const VIEW_CACHE_STALE_NOTE =
    "This app's cached views were cleared after the change, so the next read fetches them fresh.";

/**
 * Reminder attached to knack_update_field responses (dry-run and live) whenever the
 * update touches relationship: whether Knack's PUT merges or fully replaces a partial
 * relationship has not been measured. A partial format is replaced whole (measured 20
 * October), so knack_update_field merges that one itself.
 */
export const NESTED_MERGE_UNCERTAINTY_NOTE =
    "Knack's merge behaviour for a partial relationship object is unverified — check knack_get_field afterwards.";

/**
 * How the field Knack stored differs from what was sent. Knack reports success either
 * way: a repeated name comes back as "<name> Copy", and an update sent without `type`
 * HTML-escapes the strings in its format, so `{field_1} > 2` is saved as
 * `{field_1} &gt; 2` and the equation stops working (both seen on 20 October).
 *
 * @param sent The create or update body that was sent.
 * @param stored The field as Knack's response returned it.
 * @returns One clause per difference; empty when the stored field matches.
 */
export function storedFieldMismatches(
    sent: Record<string, unknown>,
    stored: Record<string, unknown>,
): string[] {
    const mismatches: string[] = [];
    if (
        typeof sent.name === 'string' &&
        typeof stored.name === 'string' &&
        stored.name.trim() !== sent.name.trim()
    ) {
        mismatches.push(
            `the name was saved as "${stored.name}", not "${sent.name}"`,
        );
    }
    const storedFormat = asRecord(stored.format);
    for (const [key, value] of Object.entries(asRecord(sent.format) ?? {})) {
        const kept = storedFormat?.[key];
        if (
            typeof value === 'string' &&
            typeof kept === 'string' &&
            kept !== value
        ) {
            mismatches.push(
                `format.${key} was saved as "${kept}", not "${value}"`,
            );
        }
    }
    return mismatches;
}

export type FieldWriteMatchCriteria =
    { fieldKey: string } | { name: string; type: string };

/**
 * Locate the field a create/update field request just touched inside Knack's raw write
 * response. Most field writes return a compact `{ field: {...} }` body, but Knack's API
 * returns the full application schema (every object's field list) for connection-field
 * writes, since a connection also updates the cross-object relationship graph — that body
 * can run into tens of thousands of characters. This searches whichever shape the response
 * actually took so the caller can project a huge response down to just the touched field.
 *
 * @param body Raw Knack API response body.
 * @param objectKey Object the field write targeted.
 * @param criteria Match by fieldKey (updates, where the key is already known) or by
 *   name+type (creates, where Knack assigns the key).
 * @returns The matching field record, or undefined if the shape wasn't recognised.
 */
export function findFieldInFieldWriteResponse(
    body: unknown,
    objectKey: string,
    criteria: FieldWriteMatchCriteria,
): Record<string, unknown> | undefined {
    const root = asRecord(body);
    if (!root) return undefined;

    const matchesCriteria = (field: Record<string, unknown>): boolean =>
        'fieldKey' in criteria
            ? field.key === criteria.fieldKey
            : field.name === criteria.name && field.type === criteria.type;

    const directField = asRecord(root.field);
    if (directField && matchesCriteria(directField)) return directField;

    const objectsContainer =
        asRecord(root.application)?.objects ?? root.objects;
    const objects = Array.isArray(objectsContainer) ? objectsContainer : [];
    for (const objEntry of objects) {
        const obj = asRecord(objEntry);
        if (!obj || obj.key !== objectKey) continue;
        const fields = Array.isArray(obj.fields) ? obj.fields : [];
        const matches = fields
            .map((f) => asRecord(f))
            .filter((f): f is Record<string, unknown> =>
                Boolean(f && matchesCriteria(f)),
            );
        // fieldKey is a genuine unique identifier, so a single match is trustworthy
        // (more than one would mean corrupted data, not a realistic case). name+type
        // is not unique within an object (Knack allows duplicate field names) — with
        // more than one match there is no reliable way to tell which entry is the one
        // just created, so return undefined rather than guess in either case.
        if (matches.length === 1) return matches[0];
    }

    return undefined;
}

export type EquationTokenCheck = {
    errors: string[];
    warnings: string[];
};

export const FIELD_KEY_PATTERN = /^field_\d+$/i;
export const FIELD_ALIAS_OBJECT_FIELD_KEY_PATTERN =
    /^(object_\d+)\.(field_\d+)$/i;

/**
 * Validate the {...} reference tokens in an equation string against the cached schema.
 * Knack silently resolves an unmatched token to 0 rather than erroring, so catching bad
 * references here — before the write reaches a live app — is the only safety net available.
 *
 * @param schema Cached schema for the app the field belongs to.
 * @param objectKey Object the equation field lives on.
 * @param equation Raw equation string from format.equation.
 * @returns Errors for tokens that cannot resolve, and warnings for tokens that resolve unreliably.
 */
export function validateEquationTokens(
    schema: CachedSchema,
    objectKey: string,
    equation: string,
): EquationTokenCheck {
    const errors: string[] = [];
    const warnings: string[] = [];

    const object = schema.objects?.find((entry) => entry.key === objectKey);
    if (!object) {
        warnings.push(
            `Could not validate equation tokens: object ${objectKey} was not found in the cached schema, so this write is going out unchecked. Run knack_cache with appKey set to this app plus refresh:true, warm:true and re-check if that is unexpected.`,
        );
        return { errors, warnings };
    }

    const fieldsByKey = new Map(
        (object.fields || []).map((field) => [field.key, field]),
    );
    const objectsByKey = new Map(
        (schema.objects || []).map((entry) => [entry.key, entry]),
    );

    const isCrossableConnection = (field: CachedField): boolean =>
        field.type === 'connection' &&
        Boolean(field.connectedObject) &&
        !field.allowsMultiple;

    const tokens = equation.match(/\{[^{}]+\}/g) || [];
    for (const rawToken of tokens) {
        const token = rawToken.slice(1, -1);
        const parts = token.split('.');

        if (parts.length === 1) {
            const [fieldKey] = parts;
            if (!FIELD_KEY_PATTERN.test(fieldKey)) {
                warnings.push(
                    `Token {${token}} looks name-based rather than a field key. Name-based tokens have been observed to resolve inconsistently (correct on one read, 0 on the next) — prefer {field_key}.`,
                );
                continue;
            }
            if (fieldsByKey.has(fieldKey)) continue;

            let hint = '';
            for (const field of object.fields || []) {
                if (!isCrossableConnection(field) || !field.connectedObject) {
                    continue;
                }
                const connectedObject = objectsByKey.get(field.connectedObject);
                if (
                    connectedObject?.fields?.some(
                        (candidate) => candidate.key === fieldKey,
                    )
                ) {
                    hint = ` It exists on connected object ${field.connectedObject} — did you mean {${field.key}.${fieldKey}}?`;
                    break;
                }
            }
            errors.push(
                `Token {${token}} does not match any field on ${objectKey}.${hint}`,
            );
            continue;
        }

        if (parts.length === 2) {
            const [connectionKey, targetKey] = parts;

            if (/^object_\d+$/i.test(connectionKey)) {
                errors.push(
                    `Token {${token}} qualifies by object key (${connectionKey}), which equations do not accept. Use {connection_field_key.target_field_key} instead — the connection *field* on ${objectKey} that points at ${connectionKey}, not the object key itself.`,
                );
                continue;
            }

            if (
                !FIELD_KEY_PATTERN.test(connectionKey) ||
                !FIELD_KEY_PATTERN.test(targetKey)
            ) {
                warnings.push(
                    `Token {${token}} looks name-based rather than {connection_field_key.target_field_key}. Name-based tokens have been observed to resolve inconsistently — prefer the field-key form.`,
                );
                continue;
            }

            const connectionField = fieldsByKey.get(connectionKey);
            if (!connectionField) {
                errors.push(
                    `Token {${token}}: ${connectionKey} is not a field on ${objectKey}.`,
                );
                continue;
            }
            if (connectionField.type !== 'connection') {
                errors.push(
                    `Token {${token}}: ${connectionKey} is a ${connectionField.type ?? 'non-connection'} field on ${objectKey}, not a connection — only many-to-one / one-to-one connections can be crossed in an equation.`,
                );
                continue;
            }
            if (connectionField.allowsMultiple) {
                errors.push(
                    `Token {${token}}: ${connectionKey} allows multiple connected records (many-to-many or one-to-many) — Knack equations can only cross many-to-one / one-to-one connections.`,
                );
                continue;
            }
            if (!connectionField.connectedObject) {
                warnings.push(
                    `Token {${token}}: could not verify — connection field ${connectionKey} has no resolvable target object in the cached schema.`,
                );
                continue;
            }

            const connectedObject = objectsByKey.get(
                connectionField.connectedObject,
            );
            if (!connectedObject) {
                warnings.push(
                    `Token {${token}}: could not verify — connected object ${connectionField.connectedObject} is not in the cached schema.`,
                );
                continue;
            }

            const hasTarget = (connectedObject.fields || []).some(
                (candidate) => candidate.key === targetKey,
            );
            if (!hasTarget) {
                errors.push(
                    `Token {${token}}: field ${targetKey} does not exist on connected object ${connectionField.connectedObject} (via ${connectionKey}).`,
                );
            }
            continue;
        }

        warnings.push(
            `Token {${token}} has more than one "." and could not be validated.`,
        );
    }

    return { errors, warnings };
}
