/**
 * Field mutation tools: create, update, delete and duplicate fields through the Knack
 * Builder API. Every write is preflighted locally (payload contract, equation tokens,
 * KTL keyword protection) before a request is made, and dryRun returns the preflight
 * result without persisting anything.
 */
import { z } from 'zod';

import type { AppConfig } from '../config.js';
import type { KnackContext } from '../context.js';
import type { KnackApiResult } from '../http.js';
import {
    DATE_FORMATS,
    buildDateFieldFormat,
    readAppTimeZone,
} from '../lib/date-field-defaults.js';
import {
    deprecatedKeywordWarnings,
    expandMcpKeywords,
    getMcpKeywords,
    getSchemaLockReasons,
    getTableLockReason,
    looseningKeywords,
    ruleFieldRefusal,
} from '../lib/field-exclusion.js';
import { readFieldDescription } from '../lib/field-description.js';
import {
    NESTED_MERGE_UNCERTAINTY_NOTE,
    SCHEMA_CACHE_STALE_NOTE,
    STAMP_NAME_ERROR,
    appendKtlNote,
    descriptionAsPlainText,
    findFieldInFieldWriteResponse,
    isStampName,
    normalizeFieldDescriptionForWrite,
    parseJsonObjectInput,
    preserveKtlNote,
    storedFieldMismatches,
    unstampedKtlNote,
    validateEquationTokens,
    validateFieldPayload,
} from '../lib/field-payload.js';
import {
    type FieldPlacement,
    equationOrderWarnings,
    isComputedFieldType,
    planFieldOrder,
    readSortedFieldKeys,
} from '../lib/field-order.js';
import {
    containsKtlKeywordToken,
    extractKtlKeywordsFromText,
} from '../lib/field-references.js';
import {
    asRecord,
    deepMergeRecords,
    parseJsonObjectArray,
    readWireObjectEntity,
} from '../lib/util.js';
import {
    applyRuleEdit,
    assignNumericRuleKeys,
    completeRuleCriteria,
    missingValueTypeReport,
    readRuleArray,
} from '../lib/rule-edits.js';
import { readObjectDescription } from '../lib/object-description.js';
import { deepEqual } from '../lib/structural-diff.js';
import { type AnyToolDef, defineTool } from '../registry.js';
import { getInlineDetail, makeTextResponse, toolReplies } from '../response.js';

const UNCHECKED_EQUATION_WARNING =
    'Could not validate equation tokens: no schema is available (neither runtime API nor schema.json) for this app, so this write is going out unchecked.';

const NOTED_BY_DESCRIPTION_CREATE =
    'Human who instructed this field to be created; required unless omitNoteStamp. The description is stored as _notes=[<description> | <name> on dd/mm/yyyy], recording who added the field and when.';

/** Shared by knack_create_field and knack_update_field. */
const OMIT_NOTE_STAMP_DESCRIPTION =
    'Write _notes=[<description>] with no "| <name> on <date>" stamp, and remove any stamp already there. The stamp means who added the field and when: use this when that is not known (e.g. notes for an older field) rather than stamping the note-writer and today. notedBy not needed. On update with no description, it removes the stamp from the stored one.';

/** Field types whose meaning is rarely clear from a name: they should say what they do. */
function needsDescriptionText(type: string): boolean {
    return isComputedFieldType(type) || type === 'connection';
}

const NOTED_BY_DESCRIPTION_UPDATE =
    'Human who instructed this description change. Required (non-empty) only when the field has no _notes yet (first note being added) or when restampNote is true. Otherwise the existing _notes attribution (<name> on <date>) is preserved untouched — it records who added the field and when, not who last edited it.';

/**
 * Validate the {...} tokens of an equation against the cached schema. Errors block the
 * write; warnings ride along on the response.
 */
async function checkEquation(
    ctx: KnackContext,
    app: AppConfig,
    objectKey: string,
    equation: string,
): Promise<{ errors: string[]; warnings: string[] }> {
    const { schema } = await ctx.getSchema(app);
    if (!schema) return { errors: [], warnings: [UNCHECKED_EQUATION_WARNING] };
    return validateEquationTokens(schema, objectKey, equation);
}

/**
 * A refusal when the field (or, for a whole-object change, any field on the object) is
 * schema-locked or hidden; null when the change may go ahead.
 */
export async function refuseSchemaLockedField(
    ctx: KnackContext,
    app: AppConfig,
    objectKey: string,
    fieldKey: string | undefined,
    action: string,
    liveFields?: unknown,
) {
    const reasons = await getSchemaLockReasons(
        ctx,
        app,
        objectKey,
        fieldKey,
        liveFields,
    );
    if (!reasons.length) return null;
    return makeTextResponse({
        ok: false,
        appKey: app.appKey,
        objectKey,
        ...(fieldKey ? { fieldKey } : {}),
        action: `${action}_preflight`,
        errors: reasons.map(
            (reason) =>
                `${reason}, so its definition cannot be changed through MCP. A person can change it, or remove the keyword, in the Knack builder.`,
        ),
    });
}

/**
 * Check that a duplicated field kept every `_mcp_*` keyword its source had, and write
 * the source's description back once if not. `ok: false` means the copy exists but may
 * be less protected than its source, which a person must fix.
 */
async function ensureCopyKeepsKeywords(
    ctx: KnackContext,
    app: AppConfig,
    objectKey: string,
    sourceField: Record<string, unknown>,
    createdField: Record<string, unknown> | undefined,
): Promise<{ ok: boolean; message: string; fieldKey?: string }> {
    const wanted = getMcpKeywords(readFieldDescription(sourceField));
    if (!wanted.length || !expandMcpKeywords(wanted).size)
        return { ok: true, message: '' };
    const fieldKey =
        typeof createdField?.key === 'string' ? createdField.key : undefined;
    const missing = (field: Record<string, unknown> | undefined) => {
        const kept = getMcpKeywords(readFieldDescription(field));
        return wanted.filter((keyword) => !kept.includes(keyword));
    };
    if (!fieldKey) {
        return {
            ok: false,
            message: `The copy was created, but it could not be found in Knack's response to check that it kept ${wanted.join(', ')}. Find it with knack_get_object on ${objectKey} and check its description in the Knack builder before any data goes into it.`,
        };
    }
    if (!missing(createdField).length)
        return { ok: true, message: '', fieldKey };

    const description = readFieldDescription(sourceField);
    const repair = await ctx.request(
        app,
        `/objects/${objectKey}/fields/${fieldKey}`,
        {
            method: 'PUT',
            body: JSON.stringify({ description, meta: { description } }),
        },
    );
    const repaired = repair.ok
        ? findFieldInFieldWriteResponse(repair.body, objectKey, { fieldKey })
        : undefined;
    const stillMissing = missing(repaired);
    if (repair.ok && repaired && !stillMissing.length)
        return { ok: true, message: '', fieldKey };
    return {
        ok: false,
        fieldKey,
        message: `The copy ${fieldKey} was created without ${stillMissing.join(', ')} from its source, and putting ${stillMissing.length === 1 ? 'it' : 'them'} back failed. Add ${stillMissing.join(', ')} to ${fieldKey}'s description in the Knack builder before any data goes into it.`,
    };
}

/**
 * Why a new field may not take this name, or null when it may. Knack does not refuse a
 * repeated name: it saves the new field as "<name> Copy" and reports success. A name that
 * differs only in case is saved as sent (measured 20 October), so it is not a clash.
 */
function nameClashError(
    objectKey: string,
    name: string,
    fields: ReadonlyArray<{ key?: unknown; name?: unknown }> | undefined,
): string | null {
    const clash = fields?.find(
        (field) =>
            typeof field.name === 'string' && field.name.trim() === name.trim(),
    );
    if (!clash) return null;
    return `${objectKey} already has a field named "${name}" (${String(clash.key)}). Knack would save this one as "${name} Copy" without saying so. Choose another name.`;
}

/**
 * The errors to return when Knack accepted a field write but stored something other
 * than what was sent (see storedFieldMismatches).
 */
function storedMismatchErrors(
    sent: Record<string, unknown>,
    stored: Record<string, unknown> | undefined,
    written: string,
): string[] {
    if (!stored) return [];
    return storedFieldMismatches(sent, stored).map(
        (mismatch) =>
            `${written}, but ${mismatch}. Fix it with knack_update_field or in the Knack builder.`,
    );
}

/**
 * The body to PUT for a field update. Knack replaces a field's whole format on update, and
 * without `type` in the body it HTML-escapes the strings in format, which breaks an
 * equation's `<` and `>` (both measured 20 October). So a format change is merged over the
 * current format and sent with the type. A type change brings its own format, sent as given.
 * Strings outside format (name, description, rules) are stored as sent without the type.
 */
function fieldUpdateBody(
    current: Record<string, unknown>,
    changes: Record<string, unknown>,
): Record<string, unknown> {
    const format = asRecord(changes.format);
    if (!format) return changes;
    const typeChanges =
        typeof changes.type === 'string' && changes.type !== current.type;
    return {
        ...changes,
        type: changes.type ?? current.type,
        format: typeChanges
            ? format
            : deepMergeRecords(asRecord(current.format) ?? {}, format),
    };
}

/** The field list of a raw `GET /objects/{key}` response body. */
function readObjectFields(
    body: unknown,
): Array<Record<string, unknown>> | undefined {
    const fields = readWireObjectEntity(body)?.fields;
    if (!Array.isArray(fields)) return undefined;
    return fields
        .map((entry) => asRecord(entry))
        .filter((entry): entry is Record<string, unknown> => Boolean(entry));
}

export const createField = defineTool({
    name: 'knack_create_field',
    description:
        'Create a field on an object; dryRun validates and previews the definition without creating it.',
    access: 'write',
    input: {
        appKey: z.string().optional(),
        objectKey: z.string(),
        name: z.string(),
        type: z
            .string()
            .describe('e.g. short_text, number, connection, equation'),
        required: z.boolean().default(false),
        unique: z.boolean().default(false),
        format: z.string().optional().describe('Format object as JSON'),
        relationship: z
            .string()
            .optional()
            .describe('Relationship object as JSON (connections)'),
        description: z
            .string()
            .describe('Required. A few words if the field is obvious'),
        notedBy: z.string().optional().describe(NOTED_BY_DESCRIPTION_CREATE),
        omitNoteStamp: z
            .boolean()
            .default(false)
            .describe(OMIT_NOTE_STAMP_DESCRIPTION),
        dateFormat: z
            .enum(DATE_FORMATS)
            .optional()
            .describe("date_time: default follows the app's time zone"),
        includeTime: z
            .boolean()
            .optional()
            .describe('date_time: store a 24-hour time (default: no time)'),
        dryRun: z.boolean().default(false),
    },
    handler: async (
        {
            appKey,
            objectKey,
            name,
            type,
            required,
            unique,
            format,
            relationship,
            description,
            notedBy,
            omitNoteStamp,
            dateFormat,
            includeTime,
            dryRun,
        },
        ctx,
    ) => {
        const app = ctx.getApp(appKey);

        const payload: Record<string, unknown> = {
            name,
            type,
            required,
            unique,
        };

        const validationErrors: string[] = [];
        let equationWarnings: string[] = [];

        // Every field carries a description and who added it and when, all inside one
        // _notes=[...] note. An obvious field needs only a few words ("Updated on");
        // whitespace-only input counts as none rather than being sent through as an
        // invisible description.
        const trimmedDescription = description?.trim() ?? '';
        if (!trimmedDescription) {
            validationErrors.push(
                'description is required: a few words if the field is obvious ("Updated on", "Person"), a sentence if it is not. Ask the person if unsure.',
            );
        }
        if (!omitNoteStamp && !notedBy?.trim()) {
            validationErrors.push(
                'notedBy is required: the description is stored with who added the field and when. Set omitNoteStamp instead when that is not known.',
            );
        }
        if (!omitNoteStamp && notedBy?.trim() && !isStampName(notedBy)) {
            validationErrors.push(STAMP_NAME_ERROR);
        }
        if (trimmedDescription && (omitNoteStamp || notedBy?.trim())) {
            payload.description = omitNoteStamp
                ? unstampedKtlNote(trimmedDescription)
                : appendKtlNote(trimmedDescription, notedBy!.trim());
            normalizeFieldDescriptionForWrite(payload);
        }
        // A soft nudge, never a refusal: whether a field needs words is a judgement, and
        // the caller should ask the person when unsure.
        const descriptionWarning =
            trimmedDescription &&
            needsDescriptionText(type) &&
            trimmedDescription.split(/\s+/).length < 4
                ? {
                      descriptionWarning: `${name} is ${/^[aeiou]/i.test(type) ? 'an' : 'a'} ${type} field described in only a few words. Say what it holds or calculates, or ask the person if unsure.`,
                  }
                : {};
        if (format) {
            const parsed = parseJsonObjectInput(format, 'format');
            validationErrors.push(...parsed.errors);
            if (parsed.payload) {
                payload.format = parsed.payload;
                const equation = parsed.payload.equation;
                if (typeof equation === 'string' && equation.trim()) {
                    const check = await checkEquation(
                        ctx,
                        app,
                        objectKey,
                        equation,
                    );
                    validationErrors.push(...check.errors);
                    equationWarnings = check.warnings;
                }
            }
        }
        if (relationship) {
            const parsed = parseJsonObjectInput(relationship, 'relationship');
            validationErrors.push(...parsed.errors);
            if (parsed.payload) payload.relationship = parsed.payload;
        }

        // A date field left to Knack gets US dates and no time; this one follows the
        // app's time zone instead (see lib/date-field-defaults.ts).
        let dateField: Record<string, unknown> | undefined;
        if (type === 'date_time') {
            const defaults = buildDateFieldFormat({
                timeZone: readAppTimeZone(await ctx.getRuntimeMetadata(app)),
                dateFormat,
                includeTime,
                given: asRecord(payload.format) ?? undefined,
            });
            if (defaults.format) payload.format = defaults.format;
            dateField = defaults.summary;
        } else if (dateFormat !== undefined || includeTime !== undefined) {
            validationErrors.push(
                `dateFormat and includeTime only apply to a date_time field, not ${type}.`,
            );
        }
        // Left to Knack, a phone field gets the US format "(999) 999-9999", which rejects
        // UK numbers. "any" takes what is typed; a format the caller gave is kept.
        if (type === 'phone') {
            const given = asRecord(payload.format) ?? {};
            payload.format = { format: 'any', extension: false, ...given };
        }
        validationErrors.push(...validateFieldPayload(payload, true));
        // An old keyword name still works; this only asks for the new one.
        const deprecation = deprecatedKeywordWarnings(
            getMcpKeywords(
                typeof payload.description === 'string'
                    ? payload.description
                    : undefined,
            ),
        );
        const keywordWarnings = deprecation.length
            ? { keywordWarnings: deprecation }
            : {};
        // The cache first, so a dry run reports a lock it already knows about; a real
        // create reads the table live below, just before sending.
        // A real create reads the table live below and lets that decide, since the cache
        // can still hold a lock a person has just taken off.
        const tableLock = dryRun
            ? await getTableLockReason(ctx, app, objectKey)
            : null;
        if (tableLock) {
            validationErrors.push(
                `${tableLock}, so no field can be added to it through MCP. A person can add it, or remove the keyword, in the Knack builder.`,
            );
        }
        // The same split for a repeated name: the cache for a dry run, the live table for
        // a real create (the cache only when the live read fails).
        const readCachedFields = async () =>
            (await ctx.getSchema(app)).schema?.objects?.find(
                (entry) => entry.key === objectKey,
            )?.fields;
        if (dryRun) {
            const clash = nameClashError(
                objectKey,
                name,
                await readCachedFields(),
            );
            if (clash) validationErrors.push(clash);
        }

        if (validationErrors.length) {
            return makeTextResponse({
                ok: false,
                appKey: app.appKey,
                objectKey,
                action: 'create_field_preflight',
                errors: validationErrors,
            });
        }

        if (dryRun) {
            return makeTextResponse({
                ok: true,
                appKey: app.appKey,
                objectKey,
                action: 'create_field_dry_run',
                dryRun: true,
                wouldCreate: payload,
                ...keywordWarnings,
                ...descriptionWarning,
                ...(dateField ? { dateField } : {}),
                ...(equationWarnings.length ? { equationWarnings } : {}),
            });
        }

        // Read live, as the other schema tools do: a person may have just added
        // _mcp_tablelock in the builder, and the cache would not show it for minutes.
        const liveObject = await ctx.request(app, `/objects/${objectKey}`);
        // With no live field list (the read failed) the cached lock stands, so a failed
        // read never lets a create through a table the cache knows is locked.
        const liveFields = liveObject.ok
            ? readObjectFields(liveObject.body)
            : undefined;
        const liveTableLock = await getTableLockReason(
            ctx,
            app,
            objectKey,
            liveFields,
        );
        const liveClash = nameClashError(
            objectKey,
            name,
            liveFields ?? (await readCachedFields()),
        );
        if (liveTableLock || liveClash) {
            return makeTextResponse({
                ok: false,
                appKey: app.appKey,
                objectKey,
                action: 'create_field_preflight',
                errors: liveTableLock
                    ? [
                          `${liveTableLock}, so no field can be added to it through MCP. A person can add it, or remove the keyword, in the Knack builder.`,
                      ]
                    : [liveClash],
            });
        }

        const result = await ctx.request(app, `/objects/${objectKey}/fields`, {
            method: 'POST',
            body: JSON.stringify(payload),
        });

        // A compact response is the created field itself, whatever name Knack gave it;
        // the full application schema has to be searched.
        const createdField = result.ok
            ? (asRecord(asRecord(result.body)?.field) ??
              findFieldInFieldWriteResponse(result.body, objectKey, {
                  name,
                  type,
              }))
            : undefined;
        const mismatchErrors = storedMismatchErrors(
            payload,
            createdField,
            typeof createdField?.key === 'string'
                ? `The field was created as ${createdField.key}`
                : 'The field was created',
        );
        const mismatch = mismatchErrors.length
            ? { ok: false, errors: mismatchErrors }
            : {};

        if (result.ok) {
            const bodyDetail = getInlineDetail(result.body);
            if (!bodyDetail.included) {
                // Knack returns the full application schema for connection-field writes
                // (creating a connection also updates the cross-object relationship
                // graph) — project it down to the created field.
                return makeTextResponse({
                    appKey: app.appKey,
                    objectKey,
                    action: 'create_field',
                    ok: true,
                    ...mismatch,
                    status: result.status,
                    ...keywordWarnings,
                    ...descriptionWarning,
                    ...(dateField ? { dateField } : {}),
                    ...(equationWarnings.length ? { equationWarnings } : {}),
                    ...(createdField ? { field: createdField } : {}),
                    bodySizeBytes: bodyDetail.sizeBytes,
                    bodySummary: bodyDetail.summary,
                    note: createdField
                        ? "Knack's response for this write included the full application schema (expected for connection fields, since they update the cross-object relationship graph) — projected down to the created field above plus a structural summary. Call knack_get_field for the full raw field definition if needed."
                        : `Knack's response for this write included the full application schema. Could not unambiguously identify the created field in it (Knack may have saved it under another name, or the response may not have included this object at all) — call knack_get_object on ${objectKey} to find the new field's key.`,
                    cacheNote: SCHEMA_CACHE_STALE_NOTE,
                });
            }
        }

        return makeTextResponse({
            appKey: app.appKey,
            objectKey,
            action: 'create_field',
            ...(result.ok ? keywordWarnings : {}),
            ...(result.ok ? descriptionWarning : {}),
            ...(dateField && result.ok ? { dateField } : {}),
            ...(equationWarnings.length ? { equationWarnings } : {}),
            ...result,
            ...mismatch,
            ...(result.ok ? { cacheNote: SCHEMA_CACHE_STALE_NOTE } : {}),
        });
    },
});

export const updateField = defineTool({
    name: 'knack_update_field',
    description:
        'Update properties of an existing field; dryRun previews the merged definition without persisting.',
    access: 'write',
    input: {
        appKey: z.string().optional(),
        objectKey: z.string(),
        fieldKey: z.string(),
        updates: z
            .string()
            .optional()
            .describe(
                'Partial field definition as JSON (name, format, rules ...)',
            ),
        description: z
            .string()
            .optional()
            .describe('Help text (meta.description); empty string clears it'),
        notedBy: z.string().optional().describe(NOTED_BY_DESCRIPTION_UPDATE),
        restampNote: z
            .boolean()
            .default(false)
            .describe(
                'Re-attribute the _notes stamp to notedBy/now, replacing who added it. Only set this when the instructor explicitly asked to update the note attribution — an ordinary description edit preserves the original stamp.',
            ),
        omitNoteStamp: z
            .boolean()
            .default(false)
            .describe(OMIT_NOTE_STAMP_DESCRIPTION),
        confirmRemoveKtlKeywords: z
            .boolean()
            .default(false)
            .describe('Allow dropping KTL keyword tokens from the description'),
        dryRun: z.boolean().default(false),
    },
    handler: async (
        {
            appKey,
            objectKey,
            fieldKey,
            updates,
            description,
            notedBy,
            restampNote,
            omitNoteStamp,
            confirmRemoveKtlKeywords,
            dryRun,
        },
        ctx,
    ) => {
        const app = ctx.getApp(appKey);

        // The cache decides first, so an ordinary update needs no extra request. But a
        // refusal from the cache is confirmed against the live table before it stands:
        // the cache can hold a keyword a person has just removed in the builder, and
        // would go on refusing a write that is now allowed (measured on the playground,
        // 30 September). The live fields win whenever they could be read.
        let liveObject: KnackApiResult | undefined;
        let liveFieldList: Array<Record<string, unknown>> | undefined;
        const cachedLock = await refuseSchemaLockedField(
            ctx,
            app,
            objectKey,
            fieldKey,
            'update_field',
        );
        if (cachedLock) {
            liveObject = await ctx.request(app, `/objects/${objectKey}`);
            liveFieldList = liveObject.ok
                ? readObjectFields(liveObject.body)
                : undefined;
            const liveLock = await refuseSchemaLockedField(
                ctx,
                app,
                objectKey,
                fieldKey,
                'update_field',
                liveFieldList,
            );
            if (liveLock) return liveLock;
        }

        if (!updates && description === undefined && !omitNoteStamp) {
            return makeTextResponse({
                ok: false,
                appKey: app.appKey,
                objectKey,
                fieldKey,
                action: 'update_field_preflight',
                errors: [
                    'Provide updates and/or description — nothing to update.',
                ],
            });
        }
        if (omitNoteStamp && restampNote) {
            return makeTextResponse({
                ok: false,
                appKey: app.appKey,
                objectKey,
                fieldKey,
                action: 'update_field_preflight',
                errors: [
                    'Set restampNote or omitNoteStamp, not both: one writes a stamp, the other removes it.',
                ],
            });
        }
        if (!omitNoteStamp && notedBy?.trim() && !isStampName(notedBy)) {
            return makeTextResponse({
                ok: false,
                appKey: app.appKey,
                objectKey,
                fieldKey,
                action: 'update_field_preflight',
                errors: [STAMP_NAME_ERROR],
            });
        }

        const parsed = updates
            ? parseJsonObjectInput(updates, 'updates')
            : {
                  payload: {} as Record<string, unknown>,
                  errors: [] as string[],
              };
        if (description !== undefined && parsed.payload) {
            // Plain top-level assignment (no HTML wrapping) so this stays consistent with
            // knack_create_field, and so it actually takes precedence over a raw
            // "description" key already in `updates` — the note-stamping logic below acts
            // on whichever value wins here.
            parsed.payload = { ...parsed.payload, description };
        }

        if (parsed.payload) {
            // A non-string description (e.g. `{"description": null}` sent through raw
            // `updates` JSON) must be refused rather than silently coerced to '' below —
            // that would clear the description when the caller likely made a mistake, not
            // asked for a clear. An explicit "" is still the way to clear it.
            if (
                Object.hasOwn(parsed.payload, 'description') &&
                typeof parsed.payload.description !== 'string'
            ) {
                parsed.errors.push(
                    'description in updates must be a string — use "" to clear it, or omit the key to leave it unchanged.',
                );
            }
            const metaRecord = asRecord(parsed.payload.meta);
            if (
                metaRecord &&
                Object.hasOwn(metaRecord, 'description') &&
                typeof metaRecord.description !== 'string'
            ) {
                parsed.errors.push(
                    'meta.description in updates must be a string — use "" to clear it, or omit the key to leave it unchanged.',
                );
            }
        }

        const validationErrors = [
            ...parsed.errors,
            ...(parsed.payload
                ? validateFieldPayload(parsed.payload, false)
                : []),
        ];

        let equationWarnings: string[] = [];
        const equation = parsed.payload?.format
            ? asRecord(parsed.payload.format)?.equation
            : undefined;
        const hasEquation =
            typeof equation === 'string' && Boolean(equation.trim());
        if (hasEquation) {
            const check = await checkEquation(ctx, app, objectKey, equation);
            validationErrors.push(...check.errors);
            equationWarnings = check.warnings;
        }

        if (validationErrors.length) {
            return makeTextResponse({
                ok: false,
                appKey: app.appKey,
                objectKey,
                fieldKey,
                action: 'update_field_preflight',
                errors: validationErrors,
            });
        }

        let descriptionKeyPresent = Boolean(
            parsed.payload &&
            (Object.hasOwn(parsed.payload, 'description') ||
                typeof asRecord(parsed.payload.meta)?.description === 'string'),
        );

        // A new formula, or a field turned into one, can read a computed field placed
        // after it, and Knack evaluates them in field order: the GAP-Track KPI target
        // (field_2633) read helpers it sat above and saved stale values (28 September).
        const orderCheckNeeded =
            hasEquation || isComputedFieldType(parsed.payload?.type);
        const orderWarnings: string[] = [];
        // A format change is laid over the live format before it is sent.
        const formatChange = Boolean(asRecord(parsed.payload?.format));

        let currentField: Record<string, unknown> | undefined;
        let currentFieldFetchOk = true;
        let currentFieldFetchStatus = 0;

        if (
            dryRun ||
            descriptionKeyPresent ||
            omitNoteStamp ||
            orderCheckNeeded ||
            formatChange
        ) {
            const objResult =
                liveObject ?? (await ctx.request(app, `/objects/${objectKey}`));
            const liveFields =
                liveFieldList ??
                (objResult.ok ? readObjectFields(objResult.body) : undefined);
            currentField = liveFields?.find((entry) => entry.key === fieldKey);
            currentFieldFetchOk = Boolean(currentField);
            currentFieldFetchStatus = objResult.status;
            // The live description may carry a lock keyword the cache has not seen yet.
            const lockedLive = await refuseSchemaLockedField(
                ctx,
                app,
                objectKey,
                fieldKey,
                'update_field',
                liveFields,
            );
            if (lockedLive) return lockedLive;

            if (orderCheckNeeded) {
                // Bound to a const so the narrowing reaches the map callback.
                const changes = parsed.payload;
                if (!liveFields || !currentField || !changes) {
                    const reason = liveFields
                        ? `${fieldKey} is not among ${objectKey}'s fields`
                        : `${objectKey}'s fields could not be read (status ${objResult.status})`;
                    orderWarnings.push(
                        `${reason}, so whether ${fieldKey} reads a computed field placed after it was not checked.`,
                    );
                } else {
                    const edited = liveFields.map((entry) =>
                        entry === currentField
                            ? deepMergeRecords(entry, changes)
                            : entry,
                    );
                    orderWarnings.push(
                        ...equationOrderWarnings(
                            edited,
                            liveFields.map((entry) => String(entry.key)),
                            fieldKey,
                        ),
                    );
                }
            }
        }

        // omitNoteStamp with no new description removes the stamp from the stored one,
        // keeping its words and keywords. That needs the stored description, so it is
        // refused when the field could not be read rather than guessed at.
        if (omitNoteStamp && !descriptionKeyPresent && parsed.payload) {
            if (!currentField) {
                return makeTextResponse({
                    ok: false,
                    appKey: app.appKey,
                    objectKey,
                    fieldKey,
                    action: 'update_field_preflight',
                    errors: [
                        `omitNoteStamp with no description removes the stamp from the stored description, but ${fieldKey} could not be read (status ${currentFieldFetchStatus}). Nothing was sent.`,
                    ],
                });
            }
            parsed.payload.description = descriptionAsPlainText(
                readFieldDescription(currentField),
            );
            descriptionKeyPresent = true;
        }

        const ktlKeywordWarnings: string[] = [];
        if (descriptionKeyPresent && parsed.payload) {
            const rawNewDescription =
                (typeof parsed.payload.description === 'string'
                    ? parsed.payload.description
                    : typeof asRecord(parsed.payload.meta)?.description ===
                        'string'
                      ? (asRecord(parsed.payload.meta)!.description as string)
                      : '') || '';
            const trimmedNewDescription = rawNewDescription.trim();
            if (!trimmedNewDescription) {
                // Normalize whitespace-only (or already-empty) input to '' rather than
                // sending invisible characters through as an apparently blank description.
                parsed.payload.description = '';
            }

            if (currentField) {
                const currentDescription = readFieldDescription(currentField);

                if (trimmedNewDescription) {
                    // _notes records who *added* the note, not who last touched the field —
                    // an ordinary content edit carries the existing stamp forward untouched.
                    // Only a first-ever note, or an explicit restampNote ask, re-attributes it.
                    const hasExistingNote = containsKtlKeywordToken(
                        currentDescription,
                        '_notes',
                    );
                    if (omitNoteStamp) {
                        parsed.payload.description = unstampedKtlNote(
                            trimmedNewDescription,
                        );
                    } else if (hasExistingNote && !restampNote) {
                        parsed.payload.description = preserveKtlNote(
                            trimmedNewDescription,
                            currentDescription,
                        );
                    } else if (!notedBy?.trim()) {
                        return makeTextResponse({
                            ok: false,
                            appKey: app.appKey,
                            objectKey,
                            fieldKey,
                            action: 'update_field_preflight',
                            errors: [
                                hasExistingNote
                                    ? 'notedBy is required to restamp the _notes KTL keyword — set restampNote: true only when the instructor explicitly asked to re-attribute it.'
                                    : 'notedBy is required when adding the first _notes KTL keyword to this field — it attributes who added it and when.',
                            ],
                        });
                    } else {
                        parsed.payload.description = appendKtlNote(
                            trimmedNewDescription,
                            notedBy.trim(),
                        );
                    }
                }

                const newDescriptionForDropCheck =
                    (typeof parsed.payload.description === 'string'
                        ? parsed.payload.description
                        : '') || '';
                const currentKeywords = [
                    ...new Set(
                        extractKtlKeywordsFromText(currentDescription).map(
                            (hit) => hit.keyword,
                        ),
                    ),
                ];
                const droppedKeywords = currentKeywords.filter(
                    (keyword) =>
                        !containsKtlKeywordToken(
                            newDescriptionForDropCheck,
                            keyword,
                        ),
                );
                // By getMcpKeywords, not the KTL list: it matches `_MCP_NoData` too.
                const keptMcpKeywords = getMcpKeywords(
                    newDescriptionForDropCheck,
                );
                const droppedMcpKeywords = getMcpKeywords(
                    currentDescription,
                ).filter((keyword) => !keptMcpKeywords.includes(keyword));
                if (droppedMcpKeywords.length) {
                    return makeTextResponse({
                        ok: false,
                        appKey: app.appKey,
                        objectKey,
                        fieldKey,
                        action: 'update_field_preflight',
                        errors: [
                            `This update would drop ${droppedMcpKeywords.join(', ')} from the field description. MCP field-exclusion keywords can only be removed by a person in the Knack builder, even with confirmRemoveKtlKeywords.`,
                        ],
                        currentDescription,
                        droppedKtlKeywords: droppedKeywords,
                    });
                }
                // Adding a keyword is fine when it tightens a limit, but one that lets the
                // model write a no-data field is a person's decision.
                const loosening = looseningKeywords(
                    getMcpKeywords(currentDescription),
                    keptMcpKeywords,
                );
                if (loosening.length) {
                    return makeTextResponse({
                        ok: false,
                        appKey: app.appKey,
                        objectKey,
                        fieldKey,
                        action: 'update_field_preflight',
                        errors: [
                            `This update would add ${loosening.join(', ')}, which lets MCP write a field whose data it may not see. Only a person can add it, in the Knack builder.`,
                        ],
                        currentDescription,
                    });
                }
                if (droppedKeywords.length && !confirmRemoveKtlKeywords) {
                    return makeTextResponse({
                        ok: false,
                        appKey: app.appKey,
                        objectKey,
                        fieldKey,
                        action: 'update_field_preflight',
                        errors: [
                            `This update would drop existing KTL keyword(s) from the field description: ${droppedKeywords.join(', ')}. Keep them in the new description, or pass confirmRemoveKtlKeywords: true only after explicitly confirming the removal with the user.`,
                        ],
                        currentDescription,
                        droppedKtlKeywords: droppedKeywords,
                    });
                }
            } else {
                // The live description could not be read, but the cached one still shows
                // its _mcp_* keywords: a description leaving one out would drop it, and
                // one adding _mcp_allowwrite would loosen it, which only a person may do.
                const { schema } = await ctx.getFullSchema(app);
                const cachedKeywords = getMcpKeywords(
                    schema?.objects
                        ?.find((entry) => entry.key === objectKey)
                        ?.fields?.find((entry) => entry.key === fieldKey)
                        ?.description,
                );
                const nextKeywords = getMcpKeywords(trimmedNewDescription);
                const dropped = cachedKeywords.filter(
                    (keyword) => !nextKeywords.includes(keyword),
                );
                const loosening = looseningKeywords(
                    cachedKeywords,
                    nextKeywords,
                );
                if (dropped.length || loosening.length) {
                    return makeTextResponse({
                        ok: false,
                        appKey: app.appKey,
                        objectKey,
                        fieldKey,
                        action: 'update_field_preflight',
                        errors: [
                            dropped.length
                                ? `This update would drop ${dropped.join(', ')} from the field description (the current field could not be fetched, but the cached schema shows it). MCP field-exclusion keywords can only be removed by a person in the Knack builder.`
                                : `This update would add ${loosening.join(', ')}, which lets MCP write a field whose data it may not see (the current field could not be fetched, but the cached schema shows it). Only a person can add it, in the Knack builder.`,
                        ],
                    });
                }
                if (trimmedNewDescription && omitNoteStamp) {
                    parsed.payload.description = unstampedKtlNote(
                        trimmedNewDescription,
                    );
                } else if (trimmedNewDescription) {
                    if (!notedBy?.trim()) {
                        return makeTextResponse({
                            ok: false,
                            appKey: app.appKey,
                            objectKey,
                            fieldKey,
                            action: 'update_field_preflight',
                            errors: [
                                'notedBy is required when setting a non-empty description and the current field could not be fetched to check for an existing _notes stamp.',
                            ],
                        });
                    }
                    parsed.payload.description = appendKtlNote(
                        trimmedNewDescription,
                        notedBy.trim(),
                    );
                }
                ktlKeywordWarnings.push(
                    'Could not fetch the current field to check for KTL keywords in its existing description, so this description change is going out without that safety check.',
                );
            }
            // An old keyword name still works, and the model may not remove one, so this
            // only asks a person to move it to the new names.
            ktlKeywordWarnings.push(
                ...deprecatedKeywordWarnings(
                    getMcpKeywords(
                        typeof parsed.payload.description === 'string'
                            ? parsed.payload.description
                            : undefined,
                    ),
                ),
            );
        }

        if (parsed.payload) {
            // Covers description set via the dedicated parameter above, and via a raw
            // {"description": "..."} key inside `updates` JSON.
            normalizeFieldDescriptionForWrite(parsed.payload);
        }

        if (dryRun) {
            if (!currentFieldFetchOk || !currentField) {
                return makeTextResponse({
                    ok: false,
                    appKey: app.appKey,
                    objectKey,
                    fieldKey,
                    action: 'update_field_dry_run',
                    message: `Could not fetch current definition for ${fieldKey} on ${objectKey}.`,
                    status: currentFieldFetchStatus,
                });
            }
            const existing = currentField;
            const changedKeys = parsed.payload
                ? Object.keys(parsed.payload)
                : [];
            const sent = parsed.payload
                ? fieldUpdateBody(existing, parsed.payload)
                : undefined;
            // The format shown is the one that would be sent, which is not merged again.
            const mergedPreview = sent
                ? {
                      ...deepMergeRecords(existing, sent),
                      ...(sent.format ? { format: sent.format } : {}),
                  }
                : existing;
            const resolveCurrentValue = (key: string): unknown => {
                // The description is shown as the builder has it (meta.description),
                // not the top-level copy, which can be left behind.
                if (key === 'description')
                    return readFieldDescription(existing);
                return existing[key];
            };
            const changes: Record<string, { from: unknown; to: unknown }> = {};
            for (const key of changedKeys) {
                changes[key] = {
                    from: resolveCurrentValue(key),
                    to: mergedPreview[key],
                };
            }
            const touchesNestedPreview = changedKeys.includes('relationship');

            return makeTextResponse({
                ok: true,
                appKey: app.appKey,
                objectKey,
                fieldKey,
                action: 'update_field_dry_run',
                dryRun: true,
                currentField: existing,
                changes,
                ...(equationWarnings.length ? { equationWarnings } : {}),
                ...(orderWarnings.length ? { orderWarnings } : {}),
                ...(ktlKeywordWarnings.length ? { ktlKeywordWarnings } : {}),
                ...(touchesNestedPreview
                    ? { mergeNote: NESTED_MERGE_UNCERTAINTY_NOTE }
                    : {}),
            });
        }

        const changes = parsed.payload ?? {};
        if (formatChange && !currentField) {
            return makeTextResponse({
                ok: false,
                appKey: app.appKey,
                objectKey,
                fieldKey,
                action: 'update_field_preflight',
                errors: [
                    currentFieldFetchStatus >= 200 &&
                    currentFieldFetchStatus < 300
                        ? `${objectKey} has no field ${fieldKey}. Nothing was sent.`
                        : `${fieldKey}'s current format could not be read (status ${currentFieldFetchStatus}). Knack replaces a field's whole format on update, so sending only the keys being changed would lose the rest. Try again.`,
                ],
            });
        }
        const sent = currentField
            ? fieldUpdateBody(currentField, changes)
            : changes;
        const result = await ctx.request(
            app,
            `/objects/${objectKey}/fields/${fieldKey}`,
            {
                method: 'PUT',
                body: JSON.stringify(sent),
            },
        );
        const payloadTouchesNested = Object.hasOwn(changes, 'relationship');

        // Same connection-field bloat as knack_create_field: Knack's response can include
        // the full application schema, so the updated field is found in it.
        const updatedField = result.ok
            ? findFieldInFieldWriteResponse(result.body, objectKey, {
                  fieldKey,
              })
            : undefined;
        // Only what the caller asked to change is compared: the merged body also carries
        // the field's other format keys, and a key Knack normalises on save would turn a
        // good write into an error.
        const mismatchErrors = storedMismatchErrors(
            changes,
            updatedField,
            `${fieldKey} was updated`,
        );
        const mismatch = mismatchErrors.length
            ? { ok: false, errors: mismatchErrors }
            : {};

        if (result.ok) {
            const bodyDetail = getInlineDetail(result.body);
            if (!bodyDetail.included) {
                return makeTextResponse({
                    appKey: app.appKey,
                    objectKey,
                    fieldKey,
                    action: 'update_field',
                    ok: true,
                    ...mismatch,
                    status: result.status,
                    ...(equationWarnings.length ? { equationWarnings } : {}),
                    ...(orderWarnings.length ? { orderWarnings } : {}),
                    ...(ktlKeywordWarnings.length
                        ? { ktlKeywordWarnings }
                        : {}),
                    ...(updatedField ? { field: updatedField } : {}),
                    bodySizeBytes: bodyDetail.sizeBytes,
                    bodySummary: bodyDetail.summary,
                    note: updatedField
                        ? "Knack's response for this write included the full application schema (expected for connection fields, since they update the cross-object relationship graph) — projected down to the updated field above plus a structural summary. Call knack_get_field for the full raw field definition if needed."
                        : `Knack's response for this write included the full application schema. Could not locate ${fieldKey} in it — call knack_get_field to fetch the updated field's definition directly.`,
                    cacheNote: SCHEMA_CACHE_STALE_NOTE,
                    ...(payloadTouchesNested
                        ? { mergeNote: NESTED_MERGE_UNCERTAINTY_NOTE }
                        : {}),
                });
            }
        }

        return makeTextResponse({
            appKey: app.appKey,
            objectKey,
            fieldKey,
            action: 'update_field',
            ...(equationWarnings.length ? { equationWarnings } : {}),
            ...(orderWarnings.length ? { orderWarnings } : {}),
            ...(ktlKeywordWarnings.length ? { ktlKeywordWarnings } : {}),
            ...result,
            ...mismatch,
            ...(result.ok ? { cacheNote: SCHEMA_CACHE_STALE_NOTE } : {}),
            ...(result.ok && payloadTouchesNested
                ? { mergeNote: NESTED_MERGE_UNCERTAINTY_NOTE }
                : {}),
        });
    },
});

export const deleteField = defineTool({
    name: 'knack_delete_field',
    description: 'Permanently delete a field from an object.',
    access: 'delete',
    input: {
        appKey: z.string().optional(),
        objectKey: z.string(),
        fieldKey: z.string(),
    },
    handler: async ({ appKey, objectKey, fieldKey }, ctx) => {
        const app = ctx.getApp(appKey);
        // Read live first: a lock keyword a person has just added in the builder may not
        // be in the cache yet, and this is the change that cannot be undone.
        const objResult = await ctx.request(app, `/objects/${objectKey}`);
        const locked = await refuseSchemaLockedField(
            ctx,
            app,
            objectKey,
            fieldKey,
            'delete_field',
            readObjectFields(objResult.body),
        );
        if (locked) return locked;
        // The auto-increment field holds the table's description, and deleting it
        // deletes that too, so keep the words in the response where they can be restored.
        const heldDescription = readObjectDescription(
            readObjectFields(objResult.body),
        );
        const lostObjectDescription =
            heldDescription.fieldKey === fieldKey && heldDescription.text
                ? heldDescription.text
                : undefined;
        const result = await ctx.request(
            app,
            `/objects/${objectKey}/fields/${fieldKey}`,
            {
                method: 'DELETE',
            },
        );
        return makeTextResponse({
            appKey: app.appKey,
            objectKey,
            fieldKey,
            action: 'delete_field',
            ...(result.ok && lostObjectDescription
                ? {
                      lostObjectDescription,
                      warning: `${fieldKey} held the description of ${objectKey}, which is now gone. Add an auto-increment field and restore it with knack_update_object.`,
                  }
                : {}),
            ...result,
            ...(result.ok ? { cacheNote: SCHEMA_CACHE_STALE_NOTE } : {}),
        });
    },
});

export const duplicateField = defineTool({
    name: 'knack_duplicate_field',
    description:
        'Create a copy of an existing field under a new name on the same object.',
    access: 'write',
    input: {
        appKey: z.string().optional(),
        objectKey: z.string(),
        sourceFieldKey: z.string(),
        newName: z.string(),
    },
    handler: async ({ appKey, objectKey, sourceFieldKey, newName }, ctx) => {
        const app = ctx.getApp(appKey);

        // Fetch the object to get the source field definition.
        const objResult = await ctx.request(app, `/objects/${objectKey}`);
        const fields = readObjectFields(objResult.body);
        if (!fields) {
            return makeTextResponse({
                ok: false,
                appKey: app.appKey,
                message: 'Could not fetch object fields.',
            });
        }
        // A copy would carry the source's value rules and keywords to a field nothing
        // locks, so a locked source cannot be duplicated.
        const locked = await refuseSchemaLockedField(
            ctx,
            app,
            objectKey,
            sourceFieldKey,
            'duplicate_field',
            fields,
        );
        if (locked) return locked;

        const sourceField = fields.find((f) => f.key === sourceFieldKey);
        if (!sourceField) {
            return makeTextResponse({
                ok: false,
                appKey: app.appKey,
                message: `Source field ${sourceFieldKey} not found on ${objectKey}.`,
            });
        }
        const clash = nameClashError(objectKey, newName, fields);
        if (clash) {
            return makeTextResponse({
                ok: false,
                appKey: app.appKey,
                objectKey,
                action: 'duplicate_field',
                sourceFieldKey,
                newName,
                errors: [clash],
            });
        }

        // Clone and strip identifiers.
        const newField: Record<string, unknown> = { ...sourceField };
        delete newField.key;
        delete newField._id;
        newField.name = newName;
        // The source field may only have a top-level `description` (e.g. it predates
        // normalizeFieldDescriptionForWrite), which wouldn't reliably persist on this new
        // POST either — mirror it into meta.description too.
        normalizeFieldDescriptionForWrite(newField);

        const result = await ctx.request(app, `/objects/${objectKey}/fields`, {
            method: 'POST',
            body: JSON.stringify(newField),
        });

        // The copy starts empty, but it must be as protected as its source from the
        // start, or data written to it later could be read. Knack is sent the source's
        // description; this checks it kept the _mcp_* keywords, and puts them back once
        // if it did not.
        const protection = result.ok
            ? await ensureCopyKeepsKeywords(
                  ctx,
                  app,
                  objectKey,
                  sourceField,
                  findFieldInFieldWriteResponse(result.body, objectKey, {
                      name: newName,
                      type: String(sourceField.type ?? ''),
                  }),
              )
            : null;
        if (protection && !protection.ok) {
            return makeTextResponse({
                ok: false,
                appKey: app.appKey,
                objectKey,
                action: 'duplicate_field',
                sourceFieldKey,
                newName,
                error: 'COPY_NOT_PROTECTED',
                message: protection.message,
                ...(protection.fieldKey
                    ? { createdFieldKey: protection.fieldKey }
                    : {}),
                cacheNote: SCHEMA_CACHE_STALE_NOTE,
            });
        }

        if (result.ok) {
            const bodyDetail = getInlineDetail(result.body);
            if (!bodyDetail.included) {
                // Same connection-field bloat as knack_create_field: Knack returns the
                // full application schema, not just the field.
                const duplicatedField = findFieldInFieldWriteResponse(
                    result.body,
                    objectKey,
                    {
                        name: newName,
                        type: String(sourceField.type ?? ''),
                    },
                );
                return makeTextResponse({
                    appKey: app.appKey,
                    objectKey,
                    action: 'duplicate_field',
                    sourceFieldKey,
                    newName,
                    ok: true,
                    status: result.status,
                    ...(duplicatedField ? { field: duplicatedField } : {}),
                    bodySizeBytes: bodyDetail.sizeBytes,
                    bodySummary: bodyDetail.summary,
                    note: duplicatedField
                        ? "Knack's response for this write included the full application schema (expected for connection fields, since they update the cross-object relationship graph) — projected down to the duplicated field above plus a structural summary. Call knack_get_field for the full raw field definition if needed."
                        : `Knack's response for this write included the full application schema. Could not unambiguously identify the duplicated field in it (e.g. another field named "${newName}" of the same type may already exist on ${objectKey} — Knack field names aren't unique — or the response may not have included this object at all) — call knack_get_object on ${objectKey} to find the new field's key.`,
                    cacheNote: SCHEMA_CACHE_STALE_NOTE,
                });
            }
        }

        return makeTextResponse({
            appKey: app.appKey,
            objectKey,
            action: 'duplicate_field',
            sourceFieldKey,
            newName,
            ...result,
            ...(result.ok ? { cacheNote: SCHEMA_CACHE_STALE_NOTE } : {}),
        });
    },
});

/** A field's two rule sets as Knack stores them, and the property each lives under. */
const FIELD_RULE_SETS = {
    conditional: 'rules',
    validation: 'validation',
} as const;

/**
 * Add, replace or remove a field's conditional rules (which set its value) or
 * validation rules (which reject input), by key.
 *
 * `PUT /objects/:key/fields/:field` merges at the top level: measured on NP Place
 * Playground on 25 September, a body of `{rules, conditional}` alone set the conditional
 * rules and left the name, description (with its `_notes` stamp) and validation rules
 * as they were, and `{validation}` alone did the same the other way. So this sends only
 * the one rule set, with `conditional` kept true exactly while conditional rules exist.
 * New rules get the next free numeric key, the scheme Knack uses on field rules.
 */
export const editFieldRules = defineTool({
    name: 'knack_edit_field_rules',
    description:
        "Add, replace or remove a field's conditional or validation rules by key; sends only that rule set and reads it back.",
    access: 'write',
    input: {
        appKey: z.string().optional(),
        objectKey: z.string(),
        fieldKey: z.string(),
        ruleSet: z
            .enum(['conditional', 'validation'])
            .describe(
                "conditional = rules that set this field's value; validation = rules that reject input with a message",
            ),
        addRules: z
            .string()
            .optional()
            .describe(
                'JSON array of rules to append, e.g. conditional [{"criteria":[{"field":"field_1","operator":"is","value":"x"}],"values":[{"type":"value","field":"field_2","value":"y"}]}] or validation [{"criteria":[{"field":"field_2","operator":"is blank"}],"message":"Required"}]. Criteria default to value_type "custom"; "field" needs value_field. First matching conditional rule wins',
            ),
        replaceRules: z
            .string()
            .optional()
            .describe(
                'JSON array of whole rules, each carrying the key of the stored rule it replaces',
            ),
        removeKeys: z
            .array(z.string())
            .optional()
            .describe('Keys of rules to remove, e.g. ["2"]'),
        previewOnly: z
            .boolean()
            .optional()
            .describe('Return the edited rules without sending them'),
    },
    handler: async (
        {
            appKey,
            objectKey,
            fieldKey,
            ruleSet,
            addRules,
            replaceRules,
            removeKeys,
            previewOnly,
        },
        ctx,
    ) => {
        const app = ctx.getApp(appKey);
        ctx.getApiKey(app.appKey);
        const { respond, refuse } = toolReplies(
            app.appKey,
            'edit_field_rules',
            {
                objectKey,
                fieldKey,
                ruleSet,
            },
        );

        let added: Array<Record<string, unknown>>;
        let replacements: Array<Record<string, unknown>> | undefined;
        try {
            added = addRules
                ? completeRuleCriteria(
                      parseJsonObjectArray('addRules', addRules, 'rule'),
                      'addRules',
                  )
                : [];
            replacements = replaceRules
                ? completeRuleCriteria(
                      parseJsonObjectArray(
                          'replaceRules',
                          replaceRules,
                          'rule',
                      ),
                      'replaceRules',
                  )
                : undefined;
        } catch (error) {
            return refuse('INVALID_RULES', (error as Error).message);
        }
        if (!added.length && !replacements?.length && !removeKeys?.length) {
            return refuse(
                'NOTHING_TO_CHANGE',
                'Pass addRules, replaceRules and/or removeKeys. Nothing was sent.',
            );
        }

        const objResult = await ctx.request(app, `/objects/${objectKey}`);
        const liveFields = readObjectFields(objResult.body);
        const field = liveFields?.find((entry) => entry.key === fieldKey);
        if (!field) {
            return refuse(
                'FIELD_NOT_FOUND',
                `${fieldKey} was not found on ${objectKey}. Nothing was sent.`,
            );
        }
        const locked = await refuseSchemaLockedField(
            ctx,
            app,
            objectKey,
            fieldKey,
            'edit_field_rules',
            liveFields,
        );
        if (locked) return locked;

        // A rule reading a no-data field (a criterion, a value copied through `input`, a
        // connection path) would copy or probe its value, and one writing a no-data field
        // without _mcp_allowwrite would change data the model may not touch.
        const refusal = ruleFieldRefusal(
            await ctx.getFieldExclusions(app),
            [...added, ...(replacements ?? [])],
            'a rule',
        );
        if (refusal) return refuse(refusal.error, refusal.message);

        const property = FIELD_RULE_SETS[ruleSet];
        const existing = readRuleArray(field[property]);
        let rules: Array<Record<string, unknown>>;
        let removedKeys: string[] = [];
        let replacedKeys: string[] = [];
        try {
            rules = existing;
            if (replacements?.length || removeKeys?.length) {
                const edited = applyRuleEdit(
                    existing,
                    { removeKeys, replaceRules: replacements },
                    `${ruleSet} rule`,
                );
                rules = edited.rules;
                removedKeys = edited.removedKeys;
                replacedKeys = edited.replacedKeys;
            }
            const withKeys = assignNumericRuleKeys(rules, added, 'addRules');
            rules = [...rules, ...withKeys];
            added = withKeys;
        } catch (error) {
            return refuse('INVALID_EDIT', (error as Error).message);
        }

        const body: Record<string, unknown> =
            ruleSet === 'conditional'
                ? { rules, conditional: rules.length > 0 }
                : { validation: rules };
        const summary = {
            ruleCountBefore: existing.length,
            ruleCountAfter: rules.length,
            addedKeys: added.map((rule) => rule.key),
            replacedKeys,
            removedKeys,
        };

        if (previewOnly) {
            return respond({
                ok: true,
                previewOnly: true,
                ...summary,
                wouldSend: body,
                ...missingValueTypeReport(rules),
                rulesBefore: existing,
            });
        }

        const result = await ctx.request(
            app,
            `/objects/${objectKey}/fields/${fieldKey}`,
            { method: 'PUT', body: JSON.stringify(body) },
        );
        if (!result.ok) {
            return respond({
                ok: false,
                status: result.status,
                body: result.body,
                message:
                    'Knack refused the change. The rules below are what the field had before, unchanged.',
                rulesBefore: existing,
            });
        }

        const after = await ctx.request(app, `/objects/${objectKey}`);
        const stored = readObjectFields(after.body)?.find(
            (entry) => entry.key === fieldKey,
        );
        // Every criterion sent carries value_type, so a stored one without it was either
        // dropped by Knack (and fails the comparison) or left by an older write.
        const verified =
            Boolean(stored) &&
            deepEqual(stored?.[property] ?? [], rules) &&
            (ruleSet !== 'conditional' ||
                stored?.conditional === rules.length > 0);

        return respond({
            ok: true,
            status: result.status,
            ...summary,
            verified,
            ...(verified
                ? {}
                : {
                      warning:
                          'The rules read back from Knack differ from what was sent. Check the field in the Builder; rulesBefore restores the previous state.',
                  }),
            ...missingValueTypeReport(stored?.[property] ?? rules),
            rulesBefore: existing,
            cacheNote: SCHEMA_CACHE_STALE_NOTE,
        });
    },
});

export const updateFieldOrder = defineTool({
    name: 'knack_update_field_order',
    description:
        "Reorder an object's fields: move some before or after another field, or send the full order.",
    access: 'write',
    input: {
        appKey: z.string().optional(),
        objectKey: z.string(),
        fieldKeys: z
            .array(z.string())
            .min(1)
            .describe(
                'Fields to move, in the order they should end up. With neither after nor before: every field on the object, system fields included, in the new order',
            ),
        after: z
            .string()
            .optional()
            .describe('Place fieldKeys straight after this field'),
        before: z
            .string()
            .optional()
            .describe('Place fieldKeys straight before this field'),
        dryRun: z
            .boolean()
            .default(false)
            .describe(
                'Check the move and report where the fields land, without sending it',
            ),
    },
    handler: async (
        { appKey, objectKey, fieldKeys, after, before, dryRun },
        ctx,
    ) => {
        const app = ctx.getApp(appKey);
        const refuse = (errors: string[]) =>
            makeTextResponse({
                ok: false,
                appKey: app.appKey,
                objectKey,
                action: 'update_field_order_preflight',
                errors,
            });
        if (after !== undefined && before !== undefined)
            return refuse(['Pass after or before, not both.']);

        // The order is read live, never from the cache: the sort route takes every
        // field, so a field added since the cache was built would be left out of it.
        const objResult = await ctx.request(app, `/objects/${objectKey}`);
        const liveFields = readObjectFields(objResult.body);
        if (!objResult.ok || !liveFields)
            return refuse([
                `${objectKey}'s fields could not be read (status ${objResult.status}), so no order was sent.`,
            ]);
        // Reordering edits the table, so a table lock refuses it.
        const tableLock = await getTableLockReason(
            ctx,
            app,
            objectKey,
            liveFields,
        );
        if (tableLock)
            return refuse([
                `${tableLock}, so its fields cannot be reordered through MCP. A person can reorder them, or remove the keyword, in the Knack builder.`,
            ]);

        const current = liveFields.map((field) => String(field.key));
        const anchor = after ?? before;
        const placement: FieldPlacement =
            anchor === undefined
                ? { kind: 'full' }
                : { kind: after !== undefined ? 'after' : 'before', anchor };
        const { order, errors } = planFieldOrder(current, fieldKeys, placement);
        if (errors.length) return refuse(errors);

        const orderWarnings = equationOrderWarnings(liveFields, order);
        const summary = {
            appKey: app.appKey,
            objectKey,
            // Where each moved field lands, 1-based as the builder lists them. A full
            // order is the caller's own list, so it is not echoed back.
            ...(placement.kind === 'full'
                ? {}
                : {
                      positions: Object.fromEntries(
                          fieldKeys.map((key) => [key, order.indexOf(key) + 1]),
                      ),
                  }),
            ...(orderWarnings.length ? { orderWarnings } : {}),
        };
        if (deepEqual(order, current))
            return makeTextResponse({
                ok: true,
                action: 'update_field_order',
                unchanged: true,
                ...summary,
            });
        if (dryRun)
            return makeTextResponse({
                ok: true,
                action: 'update_field_order_dry_run',
                ...summary,
            });

        const result = await ctx.request(
            app,
            `/objects/${objectKey}/fields/sort`,
            { method: 'POST', body: JSON.stringify({ order }) },
        );
        if (!result.ok)
            return makeTextResponse({
                action: 'update_field_order',
                ...summary,
                ...result,
            });
        const sorted = readSortedFieldKeys(result.body);
        const verified = sorted !== undefined && deepEqual(sorted, order);
        return makeTextResponse({
            ok: true,
            status: result.status,
            action: 'update_field_order',
            ...summary,
            verified,
            ...(verified
                ? {}
                : {
                      warning:
                          "The order Knack returned differs from what was sent. Check the table's field list in the builder; orderBefore restores the previous order.",
                  }),
            orderBefore: current,
            cacheNote: SCHEMA_CACHE_STALE_NOTE,
        });
    },
});

export const fieldTools: AnyToolDef[] = [
    createField,
    updateField,
    editFieldRules,
    deleteField,
    duplicateField,
    updateFieldOrder,
];
