import assert from 'node:assert/strict';
import { describe, it } from 'node:test';

import { z } from 'zod';

import type { AnyToolDef } from '../registry.js';
import {
    makeApp,
    makeFakeContext,
    payloadOf,
} from '../testing/fake-context.js';
import type { RuntimeMetadata } from '../types.js';
import { editFieldRules } from './fields.js';

const parseArgs = (tool: AnyToolDef, raw: Record<string, unknown>) =>
    z.object(tool.input).parse(raw);

const CONDITIONAL_RULE = {
    key: '1',
    values: [
        {
            type: 'value',
            field: 'field_2',
            value: 'Auto',
            connection_field: null,
        },
    ],
    criteria: [{ field: 'field_1', value: 'x', operator: 'is' }],
};
const VALIDATION_RULE = {
    key: '1',
    value: '',
    message: 'No bad',
    criteria: [{ field: 'field_2', value: 'bad', operator: 'is' }],
};

/**
 * A fake Knack whose field PUT merges at the top level, as measured live.
 *
 * @param store What Knack keeps of a PUT body; all of it unless a test says otherwise.
 */
function setup(
    fieldOverrides: Record<string, unknown> = {},
    store: (body: Record<string, unknown>) => Record<string, unknown> = (
        body,
    ) => body,
) {
    const fields: Array<Record<string, unknown>> = [
        { key: 'field_1', name: 'Name', type: 'short_text' },
        {
            key: 'field_2',
            name: 'Status',
            type: 'short_text',
            conditional: true,
            rules: [CONDITIONAL_RULE],
            validation: [VALIDATION_RULE],
            meta: { description: 'keep me' },
            ...fieldOverrides,
        },
        {
            key: 'field_3',
            name: 'Secret',
            type: 'short_text',
            meta: { description: '_mcp_hidden' },
        },
        {
            key: 'field_4',
            name: 'Salary',
            type: 'number',
            meta: { description: '_mcp_writeonly' },
        },
    ];
    const metadata: RuntimeMetadata = {
        objects: [{ key: 'object_1', name: 'Staff', fields }],
    };
    const app = makeApp();
    const fake = makeFakeContext({
        apps: [app],
        runtimeMetadata: { [app.appKey]: metadata },
        responses: (apiPath, init) => {
            if (apiPath === '/objects/object_1' && !init?.method) {
                return {
                    ok: true,
                    status: 200,
                    body: { object: { key: 'object_1', fields } },
                };
            }
            if (
                apiPath === '/objects/object_1/fields/field_2' &&
                init?.method === 'PUT'
            ) {
                Object.assign(
                    fields[1],
                    store(JSON.parse(init.body as string)),
                );
                return { ok: true, status: 200, body: { field: fields[1] } };
            }
            return { ok: false, status: 404, body: {} };
        },
    });
    fake.ctx.state.activeAppKey = app.appKey;
    return { ...fake, fields };
}

const run = (
    ctx: ReturnType<typeof setup>['ctx'],
    args: Record<string, unknown>,
) =>
    editFieldRules
        .handler(
            parseArgs(editFieldRules, {
                objectKey: 'object_1',
                fieldKey: 'field_2',
                ...args,
            }),
            ctx,
        )
        .then(payloadOf);

describe('knack_edit_field_rules', () => {
    it('is a write', () => {
        assert.equal(editFieldRules.access, 'write');
    });

    it('adds a conditional rule under the next key and sends only that rule set', async () => {
        const { ctx, requests } = setup();
        const result = await run(ctx, {
            ruleSet: 'conditional',
            addRules: JSON.stringify([
                {
                    values: [
                        { type: 'value', field: 'field_2', value: 'Other' },
                    ],
                    criteria: [
                        { field: 'field_1', value: 'y', operator: 'is' },
                    ],
                },
            ]),
        });
        assert.equal(result.ok, true, JSON.stringify(result));
        assert.equal(result.verified, true);
        assert.deepEqual(result.addedKeys, ['2']);
        const put = requests.find((request) => request.method === 'PUT');
        const body = put?.body as Record<string, unknown>;
        assert.deepEqual(Object.keys(body).sort(), ['conditional', 'rules']);
        assert.equal(body.conditional, true);
        assert.equal((body.rules as unknown[]).length, 2);
    });

    it('removes the last conditional rule and turns conditional off', async () => {
        const { ctx, requests, fields } = setup();
        const result = await run(ctx, {
            ruleSet: 'conditional',
            removeKeys: ['1'],
        });
        assert.equal(result.verified, true, JSON.stringify(result));
        const body = requests.find((request) => request.method === 'PUT')
            ?.body as Record<string, unknown>;
        assert.deepEqual(body, { rules: [], conditional: false });
        // The measured merge: validation rules and the description are untouched.
        assert.deepEqual(fields[1].validation, [VALIDATION_RULE]);
        assert.deepEqual(fields[1].meta, { description: 'keep me' });
    });

    it('replaces a validation rule in place', async () => {
        const { ctx, requests } = setup();
        const replacement = { ...VALIDATION_RULE, message: 'Still no' };
        const result = await run(ctx, {
            ruleSet: 'validation',
            replaceRules: JSON.stringify([replacement]),
        });
        assert.equal(result.verified, true, JSON.stringify(result));
        const body = requests.find((request) => request.method === 'PUT')
            ?.body as Record<string, unknown>;
        assert.deepEqual(body, {
            validation: [
                {
                    ...replacement,
                    criteria: [
                        { ...replacement.criteria[0], value_type: 'custom' },
                    ],
                },
            ],
        });
    });

    // Spot object_35 field_2298, 16 December: these two criteria were stored without
    // value_type and the Builder showed their Custom Value / Field Value dropdown empty.
    it('gives the Spot criteria the value_type the Builder stores, and leaves valueless operators alone', async () => {
        const { ctx, requests } = setup();
        const result = await run(ctx, {
            ruleSet: 'conditional',
            addRules: JSON.stringify([
                {
                    criteria: [
                        { field: 'field_1', operator: 'is', value: 'No' },
                        {
                            field: 'field_1',
                            operator: 'is during the next',
                            range: 21,
                            type: 'days',
                        },
                        { field: 'field_1', operator: 'is blank' },
                        {
                            field: 'field_1',
                            operator: 'is',
                            value_type: 'field',
                            value_field: 'field_2',
                        },
                    ],
                    values: [{ type: 'value', field: 'field_2', value: 'y' }],
                },
            ]),
        });
        assert.equal(result.verified, true, JSON.stringify(result));
        const body = requests.find((request) => request.method === 'PUT')
            ?.body as { rules: Array<{ criteria: unknown[] }> };
        assert.deepEqual(body.rules[1].criteria, [
            {
                field: 'field_1',
                operator: 'is',
                value: 'No',
                value_type: 'custom',
            },
            {
                field: 'field_1',
                operator: 'is during the next',
                range: 21,
                type: 'days',
                value_type: 'custom',
            },
            { field: 'field_1', operator: 'is blank' },
            {
                field: 'field_1',
                operator: 'is',
                value_type: 'field',
                value_field: 'field_2',
            },
        ]);
        // CONDITIONAL_RULE, already stored, still has none: the reply names it.
        assert.deepEqual(result.criteriaWithoutValueType, [
            'rule 1 criteria[0] (field_1 is)',
        ]);
        assert.match(String(result.valueTypeWarning), /dropdown empty/);
    });

    it('refuses value_type "field" without value_field, and an unknown value_type', async () => {
        const { ctx, requests } = setup();
        for (const criterion of [
            { field: 'field_1', operator: 'is', value_type: 'field' },
            {
                field: 'field_1',
                operator: 'is',
                value: 'x',
                value_type: 'text',
            },
        ]) {
            const result = await run(ctx, {
                ruleSet: 'conditional',
                addRules: JSON.stringify([
                    {
                        criteria: [criterion],
                        values: [
                            { type: 'value', field: 'field_2', value: 'y' },
                        ],
                    },
                ]),
            });
            assert.equal(result.error, 'INVALID_RULES', JSON.stringify(result));
            assert.match(
                String(result.message),
                /addRules\[0\]\.criteria\[0\]/,
            );
        }
        assert.equal(
            requests.some((request) => request.method === 'PUT'),
            false,
        );
    });

    it('reports verified:false when Knack drops the value_type it was sent', async () => {
        const stripValueType = (body: Record<string, unknown>) =>
            JSON.parse(
                JSON.stringify(body).replaceAll(',"value_type":"custom"', ''),
            );
        const { ctx } = setup(
            { rules: [], conditional: false },
            stripValueType,
        );
        const result = await run(ctx, {
            ruleSet: 'conditional',
            addRules: JSON.stringify([
                {
                    criteria: [
                        { field: 'field_1', operator: 'is', value: 'x' },
                    ],
                    values: [{ type: 'value', field: 'field_2', value: 'y' }],
                },
            ]),
        });
        assert.equal(result.ok, true);
        assert.equal(result.verified, false);
        assert.deepEqual(result.criteriaWithoutValueType, [
            'rule 1 criteria[0] (field_1 is)',
        ]);
    });

    it('previewOnly sends nothing', async () => {
        const { ctx, requests } = setup();
        const result = await run(ctx, {
            ruleSet: 'validation',
            removeKeys: ['1'],
            previewOnly: true,
        });
        assert.equal(result.previewOnly, true);
        assert.equal(
            requests.some((request) => request.method === 'PUT'),
            false,
        );
    });

    it('refuses an unknown key, a no-data read, an empty edit and a locked field', async () => {
        const { ctx, requests } = setup();
        assert.equal(
            (await run(ctx, { ruleSet: 'conditional', removeKeys: ['9'] }))
                .error,
            'INVALID_EDIT',
        );
        assert.equal(
            (
                await run(ctx, {
                    ruleSet: 'validation',
                    addRules: JSON.stringify([
                        {
                            criteria: [
                                {
                                    field: 'field_3',
                                    value: 'x',
                                    operator: 'is',
                                },
                            ],
                            message: 'x',
                        },
                    ]),
                })
            ).error,
            'NO_DATA_FIELD',
        );
        // A conditional value copying the no-data field through `input`, and a
        // criterion reaching it across a connection path, are refused as well.
        for (const rule of [
            {
                criteria: [],
                values: [
                    { type: 'record', field: 'field_2', input: 'field_3' },
                ],
            },
            {
                criteria: [
                    { field: 'field_1.field_3', operator: 'is', value: 'x' },
                ],
                values: [{ type: 'value', field: 'field_2', value: 'y' }],
            },
        ]) {
            assert.equal(
                (
                    await run(ctx, {
                        ruleSet: 'conditional',
                        addRules: JSON.stringify([rule]),
                    })
                ).error,
                'NO_DATA_FIELD',
                JSON.stringify(rule),
            );
        }
        assert.equal(
            (await run(ctx, { ruleSet: 'validation' })).error,
            'NOTHING_TO_CHANGE',
        );

        const locked = setup({ meta: { description: '_mcp_schemalock' } });
        const refused = await run(locked.ctx, {
            ruleSet: 'validation',
            removeKeys: ['1'],
        });
        assert.equal(refused.ok, false);
        assert.match(
            JSON.stringify(refused.errors),
            /schema-locked|carries _mcp_schemalock/,
        );
        assert.equal(
            [...requests, ...locked.requests].some(
                (request) => request.method === 'PUT',
            ),
            false,
        );
    });

    it('refuses a rule that copies or tests a no-data field with _mcp_allowwrite', async () => {
        const { ctx, requests } = setup();
        for (const rule of [
            {
                criteria: [],
                values: [
                    { type: 'record', field: 'field_2', input: 'field_4' },
                ],
            },
            {
                criteria: [{ field: 'field_4', operator: 'is', value: '1' }],
                values: [{ type: 'value', field: 'field_2', value: 'y' }],
            },
        ]) {
            assert.equal(
                (
                    await run(ctx, {
                        ruleSet: 'conditional',
                        addRules: JSON.stringify([rule]),
                    })
                ).error,
                'NO_DATA_FIELD',
                JSON.stringify(rule),
            );
        }
        assert.equal(
            requests.some((request) => request.method === 'PUT'),
            false,
        );
    });
});
