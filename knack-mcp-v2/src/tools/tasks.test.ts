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
import {
    createTask,
    deleteTask,
    getTaskHistory,
    listTasks,
    parseTaskUrl,
    updateTask,
} from './tasks.js';

const parseArgs = (tool: AnyToolDef, raw: Record<string, unknown>) =>
    z.object(tool.input).parse(raw);

/** The task captured from the Builder on NPS Test App object_108, verbatim. */
const TASK = {
    name: 'Task Test 2',
    object_key: 'object_1',
    type: 'actions',
    schedule: { repeat: 'daily', date: '09/25/2026', time: '9:15AM' },
    run_status: 'running',
    action: {
        action: 'record',
        criteria: [{ field: 'field_1', operator: 'is not blank', value: '' }],
        values: [
            {
                field: 'field_2',
                type: 'record',
                input: 'field_1',
                connection_field: '',
                value: '',
            },
        ],
        email: {},
    },
    key: 'task_1',
    scheduled: true,
};

function makeMetadata(tasks: unknown[]): RuntimeMetadata {
    return {
        objects: [
            {
                key: 'object_1',
                name: 'Staff',
                tasks,
                fields: [
                    { key: 'field_1', name: 'Name', type: 'short_text' },
                    { key: 'field_2', name: 'Copy', type: 'short_text' },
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
                    {
                        key: 'field_5',
                        name: 'Other link',
                        type: 'connection',
                        relationship: {
                            object: 'object_2',
                            has: 'one',
                            belongs_to: 'many',
                        },
                    },
                ],
            },
            { key: 'object_2', name: 'Other', tasks: [], fields: [] },
        ],
    };
}

/** A fake Knack whose POST really adds the task, so the read-back sees it. */
/**
 * A fake Knack holding `tasks`.
 *
 * @param store What Knack keeps of a created task; all of it unless a test says otherwise.
 */
function setup(
    tasks: unknown[] = [TASK],
    store: (sent: Record<string, unknown>) => Record<string, unknown> = (
        sent,
    ) => sent,
) {
    const app = makeApp();
    const metadata = makeMetadata(tasks);
    const fake = makeFakeContext({
        apps: [app],
        runtimeMetadata: { [app.appKey]: metadata },
        responses: (apiPath, init) => {
            if (
                apiPath === '/objects/object_1/tasks' &&
                init?.method === 'POST'
            ) {
                const sent = JSON.parse(init.body as string) as Record<
                    string,
                    unknown
                >;
                const stored = {
                    ...store(sent),
                    key: 'task_2',
                    scheduled: true,
                };
                (
                    (metadata.objects as Array<Record<string, unknown>>)[0]
                        .tasks as unknown[]
                ).push(stored);
                return { ok: true, status: 200, body: { task: stored } };
            }
            const taskList = (
                metadata.objects as Array<Record<string, unknown>>
            )[0].tasks as Array<Record<string, unknown>>;
            const taskPath = /^\/objects\/object_1\/tasks\/(task_\d+)$/.exec(
                apiPath,
            );
            if (taskPath && init?.method === 'PUT') {
                // As measured: the body replaces the task; key and scheduled are kept.
                const index = taskList.findIndex((t) => t.key === taskPath[1]);
                const sent = JSON.parse(init.body as string) as Record<
                    string,
                    unknown
                >;
                taskList[index] = {
                    ...sent,
                    key: taskPath[1],
                    scheduled: true,
                };
                return {
                    ok: true,
                    status: 200,
                    body: { task: taskList[index] },
                };
            }
            if (taskPath && init?.method === 'DELETE') {
                const index = taskList.findIndex((t) => t.key === taskPath[1]);
                if (index >= 0) taskList.splice(index, 1);
                return { ok: true, status: 200, body: { success: true } };
            }
            return { ok: false, status: 404, body: {} };
        },
    });
    fake.ctx.state.activeAppKey = app.appKey;
    return fake;
}

const NEW_TASK = {
    objectKey: 'object_1',
    name: 'Nightly copy',
    schedule: { repeat: 'daily', date: '09/26/2026', time: '2:00AM' },
    action: JSON.stringify(TASK.action),
};

describe('knack_list_tasks', () => {
    it('lists tasks from the metadata with their object and state', async () => {
        const { ctx, requests } = setup();
        const payload = payloadOf(
            await listTasks.handler(parseArgs(listTasks, {}), ctx),
        );
        assert.equal(payload.taskCount, 1);
        const [task] = payload.tasks as Array<Record<string, unknown>>;
        assert.equal(task.key, 'task_1');
        assert.equal(task.objectKey, 'object_1');
        assert.equal(task.runStatus, 'running');
        assert.equal(task.action, 'record');
        assert.equal(requests.length, 0);
    });

    it('narrows to one object', async () => {
        const { ctx } = setup();
        const payload = payloadOf(
            await listTasks.handler(
                parseArgs(listTasks, { objectKey: 'object_2' }),
                ctx,
            ),
        );
        assert.equal(payload.taskCount, 0);
    });
});

describe('knack_create_task', () => {
    it('is a write, and creates the task paused by default', async () => {
        assert.equal(createTask.access, 'write');
        const { ctx, requests } = setup();
        const payload = payloadOf(
            await createTask.handler(parseArgs(createTask, NEW_TASK), ctx),
        );
        assert.equal(payload.ok, true, JSON.stringify(payload));
        assert.equal(payload.taskKey, 'task_2');
        assert.equal(payload.verified, true);
        assert.equal(payload.runStatus, 'paused');
        const sent = requests[0].body as Record<string, unknown>;
        assert.equal(sent.run_status, 'paused');
        assert.equal(sent.object_key, 'object_1');
        assert.equal(sent.type, 'actions');
    });

    it('completes the criteria, and verifies them on read-back', async () => {
        const action = JSON.stringify({
            ...TASK.action,
            criteria: [{ field: 'field_1', operator: 'is', value: '2027' }],
        });
        const completed = [
            {
                field: 'field_1',
                operator: 'is',
                value: '2027',
                value_type: 'custom',
            },
        ];

        const { ctx, requests } = setup();
        const payload = payloadOf(
            await createTask.handler(
                parseArgs(createTask, { ...NEW_TASK, action }),
                ctx,
            ),
        );
        assert.equal(payload.verified, true, JSON.stringify(payload));
        assert.equal('criteriaWithoutValueType' in payload, false);
        const sent = requests[0].body as { action: Record<string, unknown> };
        assert.deepEqual(sent.action.criteria, completed);

        // A Knack that drops value_type: the criteria no longer match, and the reply says so.
        const dropping = setup([TASK], (body) => {
            const sentAction = body.action as Record<string, unknown>;
            return {
                ...body,
                action: {
                    ...sentAction,
                    criteria: (sentAction.criteria as unknown[]).map(
                        (criterion) => {
                            const { value_type: _dropped, ...rest } =
                                criterion as Record<string, unknown>;
                            void _dropped;
                            return rest;
                        },
                    ),
                },
            };
        });
        const dropped = payloadOf(
            await createTask.handler(
                parseArgs(createTask, { ...NEW_TASK, action }),
                dropping.ctx,
            ),
        );
        assert.equal(dropped.verified, false);
        assert.match(String(dropped.warning), /criteria read back differently/);
        assert.deepEqual(dropped.criteriaWithoutValueType, [
            'rule #1 criteria[0] (field_1 is)',
        ]);
    });

    it('previewOnly sends nothing', async () => {
        const { ctx, requests } = setup();
        const payload = payloadOf(
            await createTask.handler(
                parseArgs(createTask, { ...NEW_TASK, previewOnly: true }),
                ctx,
            ),
        );
        assert.equal(payload.previewOnly, true);
        assert.equal(requests.length, 0);
    });

    it('refuses writing or mailing a no-data field, or an unknown one, before any request', async () => {
        const { ctx, requests } = setup();
        const withHidden = {
            ...TASK.action,
            values: [{ field: 'field_3', type: 'value', value: 'x' }],
        };
        const hidden = payloadOf(
            await createTask.handler(
                parseArgs(createTask, {
                    ...NEW_TASK,
                    action: JSON.stringify(withHidden),
                }),
                ctx,
            ),
        );
        // field_3 is _mcp_hidden: no data, and no _mcp_allowwrite.
        assert.equal(hidden.error, 'NO_WRITE_FIELD');

        // An email action quoting the no-data field would mail its value out.
        const emailing = payloadOf(
            await createTask.handler(
                parseArgs(createTask, {
                    ...NEW_TASK,
                    action: JSON.stringify({
                        action: 'email',
                        criteria: [],
                        values: [],
                        email: {
                            subject: 'Weekly',
                            message: '<p>Value: {field_3}</p>',
                            recipients: [],
                        },
                    }),
                }),
                ctx,
            ),
        );
        assert.equal(emailing.error, 'NO_DATA_FIELD');

        const withUnknown = {
            ...TASK.action,
            criteria: [{ field: 'field_99', operator: 'is', value: 'x' }],
        };
        const unknown = payloadOf(
            await createTask.handler(
                parseArgs(createTask, {
                    ...NEW_TASK,
                    action: JSON.stringify(withUnknown),
                }),
                ctx,
            ),
        );
        assert.equal(unknown.error, 'UNKNOWN_FIELD');
        assert.equal(requests.length, 0);
    });

    it('refuses a connection action naming the task object instead of the connected one', async () => {
        const { ctx, requests } = setup();
        const create = async (connection: string) =>
            payloadOf(
                await createTask.handler(
                    parseArgs(createTask, {
                        ...NEW_TASK,
                        action: JSON.stringify({
                            ...TASK.action,
                            action: 'connection',
                            connection,
                        }),
                    }),
                    ctx,
                ),
            );
        const wrong = await create('object_1.field_5');
        assert.equal(wrong.error, 'INVALID_RULE_ACTION');
        assert.match(
            String(wrong.message),
            /field_5 connects to object_2, not object_1/,
        );
        assert.equal(requests.length, 0);
        const right = await create('object_2.field_5');
        assert.equal(right.ok, true, JSON.stringify(right));
    });

    it('refuses a task that reads a no-data field, and allows one that writes it with _mcp_allowwrite', async () => {
        const { ctx, requests } = setup();
        const create = async (action: Record<string, unknown>) =>
            payloadOf(
                await createTask.handler(
                    parseArgs(createTask, {
                        ...NEW_TASK,
                        action: JSON.stringify(action),
                        previewOnly: true,
                    }),
                    ctx,
                ),
            );
        // Mailing it out, copying it into a readable field, and probing it by criteria.
        for (const action of [
            {
                action: 'email',
                criteria: [],
                values: [],
                email: { subject: 'Pay', message: '{field_4}', recipients: [] },
            },
            {
                ...TASK.action,
                values: [
                    { field: 'field_2', type: 'record', input: 'field_4' },
                ],
            },
            {
                ...TASK.action,
                criteria: [{ field: 'field_4', operator: 'is', value: '1' }],
            },
        ]) {
            const refused = await create(action);
            assert.equal(
                refused.error,
                'NO_DATA_FIELD',
                JSON.stringify(action),
            );
            assert.match(
                String(refused.message),
                /field_4 has no data access for MCP \(_mcp_writeonly\)/,
            );
        }
        const writing = await create({
            ...TASK.action,
            values: [{ field: 'field_4', type: 'value', value: '100' }],
        });
        assert.equal(writing.error, undefined, JSON.stringify(writing));
        assert.equal(writing.previewOnly, true);
        assert.equal(requests.length, 0);
    });

    it('refuses an action that is not JSON', async () => {
        const { ctx } = setup();
        const payload = payloadOf(
            await createTask.handler(
                parseArgs(createTask, { ...NEW_TASK, action: '{not json' }),
                ctx,
            ),
        );
        assert.equal(payload.error, 'INVALID_ACTION');
    });
});

describe('knack_update_task', () => {
    const run = (
        ctx: ReturnType<typeof setup>['ctx'],
        args: Record<string, unknown>,
    ) =>
        updateTask
            .handler(
                parseArgs(updateTask, {
                    objectKey: 'object_1',
                    taskKey: 'task_1',
                    ...args,
                }),
                ctx,
            )
            .then(payloadOf);

    it('sends the whole live task with only the name changed', async () => {
        const { ctx, requests } = setup();
        const result = await run(ctx, { name: 'Renamed' });
        assert.equal(result.ok, true, JSON.stringify(result));
        assert.equal(result.verified, true);
        const sent = requests[0].body as Record<string, unknown>;
        assert.equal(requests[0].method, 'PUT');
        assert.equal(requests[0].apiPath, '/objects/object_1/tasks/task_1');
        assert.equal(sent.name, 'Renamed');
        // The measured hazard: a partial body cleared run_status. The whole task goes.
        assert.equal(sent.run_status, 'running');
        assert.deepEqual(sent.action, TASK.action);
        assert.deepEqual(sent.schedule, TASK.schedule);
        assert.equal('key' in sent, false);
    });

    it('refuses an insert action with no connection or a field that is not a connection', async () => {
        const { ctx, requests } = setup();
        const insert = (extra: Record<string, unknown>) =>
            run(ctx, {
                action: JSON.stringify({
                    ...TASK.action,
                    action: 'insert',
                    ...extra,
                }),
            });
        const missing = await insert({});
        assert.equal(missing.error, 'INVALID_RULE_ACTION');
        assert.match(String(missing.message), /no valid "connection"/);
        const notConnection = await insert({ connection: 'object_2.field_2' });
        assert.equal(notConnection.error, 'INVALID_RULE_ACTION');
        assert.match(
            String(notConnection.message),
            /field_2 is not a connection field/,
        );
        assert.equal(requests.length, 0);
        const right = await insert({ connection: 'object_2.field_5' });
        assert.equal(right.ok, true, JSON.stringify(right));
    });

    it('merges a partial schedule and changes the running state', async () => {
        const { ctx, requests } = setup();
        const result = await run(ctx, {
            schedule: { time: '4:00AM' },
            runStatus: 'paused',
        });
        assert.equal(result.verified, true, JSON.stringify(result));
        const sent = requests[0].body as Record<string, unknown>;
        assert.deepEqual(sent.schedule, { ...TASK.schedule, time: '4:00AM' });
        assert.equal(sent.run_status, 'paused');
    });

    it('swaps the criteria alone, keeping the rest of the action', async () => {
        const { ctx, requests } = setup();
        const criteria = [{ field: 'field_1', operator: 'is', value: '2027' }];
        const result = await run(ctx, {
            criteria: JSON.stringify(criteria),
        });
        assert.equal(result.ok, true, JSON.stringify(result));
        const sent = requests[0].body as Record<string, unknown>;
        // A criterion with a value gains the value_type the Builder needs to show it.
        assert.deepEqual(sent.action, {
            ...TASK.action,
            criteria: [{ ...criteria[0], value_type: 'custom' }],
        });
        assert.equal(
            (await run(ctx, { criteria: '{"field":"field_1"}' })).error,
            'INVALID_CRITERIA',
        );
        assert.equal(
            (
                await run(ctx, {
                    criteria: JSON.stringify([
                        { ...criteria[0], value_type: 'field' },
                    ]),
                })
            ).error,
            'INVALID_CRITERIA',
        );
        assert.equal(
            (
                await run(ctx, {
                    criteria: '[]',
                    action: JSON.stringify(TASK.action),
                })
            ).error,
            'INVALID_ACTION',
        );
        assert.equal(
            (
                await run(ctx, {
                    criteria: JSON.stringify([
                        { field: 'field_3', operator: 'is', value: 'x' },
                    ]),
                })
            ).error,
            'NO_DATA_FIELD',
        );
    });

    it('warns when a preview would turn a paused task on', async () => {
        const { ctx, requests } = setup([{ ...TASK, run_status: 'paused' }]);
        const result = await run(ctx, {
            runStatus: 'running',
            previewOnly: true,
        });
        assert.match(String(result.warning), /turns the task on/);
        assert.equal(requests.length, 0);
    });

    it('refuses an unknown task, an empty change and writing a no-data field', async () => {
        const { ctx, requests } = setup();
        assert.equal(
            (await run(ctx, { taskKey: 'task_9', name: 'x' })).error,
            'TASK_NOT_FOUND',
        );
        assert.equal((await run(ctx, {})).error, 'NOTHING_TO_CHANGE');
        const hidden = await run(ctx, {
            action: JSON.stringify({
                ...TASK.action,
                values: [{ field: 'field_3', type: 'value', value: 'x' }],
            }),
        });
        assert.equal(hidden.error, 'NO_WRITE_FIELD');
        assert.equal(requests.length, 0);
    });
});

describe('knack_delete_task', () => {
    it('is a delete, previews, then deletes and verifies', async () => {
        assert.equal(deleteTask.access, 'delete');
        const { ctx, requests } = setup();
        const preview = payloadOf(
            await deleteTask.handler(
                parseArgs(deleteTask, {
                    objectKey: 'object_1',
                    taskKey: 'task_1',
                }),
                ctx,
            ),
        );
        assert.equal(preview.action, 'delete_task_preflight');
        assert.equal(requests.length, 0);

        const done = payloadOf(
            await deleteTask.handler(
                parseArgs(deleteTask, {
                    objectKey: 'object_1',
                    taskKey: 'task_1',
                    confirm: true,
                }),
                ctx,
            ),
        );
        assert.equal(done.ok, true);
        assert.equal(done.verified, true);
        assert.equal(requests[0].method, 'DELETE');
    });

    it('refuses a task that is not there, since Knack would answer success', async () => {
        const { ctx, requests } = setup();
        const result = payloadOf(
            await deleteTask.handler(
                parseArgs(deleteTask, {
                    objectKey: 'object_1',
                    taskKey: 'task_9',
                    confirm: true,
                }),
                ctx,
            ),
        );
        assert.equal(result.error, 'TASK_NOT_FOUND');
        assert.equal(requests.length, 0);
    });
});

describe('knack_get_task_history', () => {
    /** Rows as Powderpigs answered on 12 October 2026, newest first. */
    const LOG = [
        {
            id: 'run3',
            object_key: 'object_1',
            started_at: '2026-10-12T07:06:07.581Z',
            processed_count: 800,
            total_count: 800,
            status: 'Finished',
            ended_at: '2026-10-12T07:08:30.992Z',
        },
        {
            id: null,
            object_key: null,
            started_at: null,
            processed_count: 0,
            total_count: 0,
            status: 'Finished',
            ended_at: '2026-10-12T07:07:26.790Z',
        },
        {
            id: 'run2',
            object_key: 'object_1',
            started_at: '2026-09-28T05:06:31.806Z',
            processed_count: 581,
            total_count: 581,
            status: 'Finished (Run Manually)',
            ended_at: '2026-09-28T05:09:36.805Z',
        },
        {
            id: 'run1',
            object_key: 'object_1',
            started_at: '2025-10-12T07:03:53.572Z',
            processed_count: 0,
            total_count: 0,
            status: 'Running',
            ended_at: null,
        },
    ];
    const metadata: RuntimeMetadata = {
        application: { settings: { timezone: 'London' } },
        objects: [
            {
                key: 'object_1',
                fields: [],
                tasks: [{ ...TASK, key: 'task_1' }],
            },
        ],
    };
    const setupLog = (body: unknown = LOG) => {
        const app = makeApp();
        const fake = makeFakeContext({
            apps: [app],
            runtimeMetadata: { [app.appKey]: metadata },
            responses: () => ({ ok: true, status: 200, body }),
        });
        fake.ctx.state.activeAppKey = app.appKey;
        return fake;
    };
    const run = (
        ctx: ReturnType<typeof setupLog>['ctx'],
        args: Record<string, unknown>,
    ) =>
        getTaskHistory
            .handler(parseArgs(getTaskHistory, args), ctx)
            .then(payloadOf);

    it('parses a builder task URL', () => {
        assert.deepEqual(
            parseTaskUrl(
                'https://builder.knack.com/powderpigs/powderpigs/tasks/objects/object_8/task_51/history',
            ),
            { objectKey: 'object_8', taskKey: 'task_51' },
        );
        assert.equal(parseTaskUrl('https://builder.knack.com/a/b/pages'), null);
    });

    it('reads the whole log for the task from the URL and shapes each run', async () => {
        const { ctx, requests } = setupLog();
        const result = await run(ctx, {
            url: 'https://builder.knack.com/a/b/tasks/objects/object_1/task_1/history',
        });
        assert.equal(getTaskHistory.access, 'read');
        assert.equal(
            requests[0].apiPath,
            '/applications/000000000000000000000000/joblogs/?task_key=task_1&object_key=object_1&limit=0&sort=-1',
        );
        assert.equal(result.taskName, TASK.name);
        assert.equal(result.timeZone, 'London');
        // The all-null row is dropped.
        assert.equal(result.totalRuns, 3);
        const runs = result.runs as Record<string, unknown>[];
        assert.deepEqual(
            runs.map((entry) => entry.id),
            ['run3', 'run2', 'run1'],
        );
        assert.deepEqual(
            {
                trigger: runs[1].trigger,
                processed: runs[1].processed,
                durationSeconds: runs[1].durationSeconds,
                startedLocal: runs[1].startedLocal,
            },
            {
                trigger: 'manual',
                processed: 581,
                durationSeconds: 185,
                startedLocal: '28 Sept 2026, 06:06',
            },
        );
        assert.equal(runs[0].trigger, 'scheduled');
        assert.equal(runs[2].unfinished, true);
    });

    it('keeps to a window and a limit', async () => {
        const { ctx } = setupLog();
        const windowed = await run(ctx, {
            objectKey: 'object_1',
            taskKey: 'task_1',
            from: '2026-01-01',
        });
        assert.equal(windowed.runsInWindow, 2);
        const limited = await run(ctx, { taskKey: 'task_1', limit: 1 });
        assert.equal(limited.returned, 1);
        assert.equal(limited.truncated, true);
    });

    it('refuses a missing task, a bad URL and a bad date before any request', async () => {
        const { ctx, requests } = setupLog();
        await assert.rejects(run(ctx, { objectKey: 'object_1' }), /taskKey/);
        await assert.rejects(
            run(ctx, { url: 'https://builder.knack.com/a/b/pages' }),
            /not a builder task URL/,
        );
        await assert.rejects(
            run(ctx, { taskKey: 'task_1', from: 'last week' }),
            /ISO 8601/,
        );
        assert.equal(requests.length, 0);
    });

    it('passes on a log Knack would not give', async () => {
        const { ctx } = setupLog({ message: 'nope' });
        const result = await run(ctx, { taskKey: 'task_1' });
        assert.equal(result.ok, false);
    });
});
