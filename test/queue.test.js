const test = require('node:test');
const assert = require('node:assert/strict');
const { TaskGraph, QueueManager } = require('../index.js');

// Always resolves. A task that fails for good never fires queue-complete, so
// waiting on that event alone hangs the suite rather than failing it.
const runQueue = (graph, options = {}) =>
  new Promise((resolve) => {
    const q = new QueueManager(graph, { concurrency: 1, ...options });
    const done = () => resolve(q);
    q.on('queue-complete', done);
    setTimeout(done, options.maxWait || 400);
    q.start();
  });

test('core loads without the optional integrations', () => {
  const m = require('../index.js');
  assert.equal(typeof m.TaskGraph, 'function');
  assert.equal(typeof m.QueueManager, 'function');
  const loaded = Object.keys(require.cache);
  for (const dep of ['express', 'socket.io', 'amqplib']) {
    assert.ok(
      !loaded.some((p) => p.includes(`node_modules/${dep}/`)),
      `${dep} should not be loaded just by requiring the package`,
    );
  }
});

test('tasks run in dependency order', async () => {
  const order = [];
  const g = new TaskGraph();
  g.addTask('a', async () => order.push('a'));
  g.addTask('b', async () => order.push('b'));
  g.addDependency('b', 'a');
  await runQueue(g);
  assert.deepEqual(order, ['a', 'b']);
});

test('a failing task is retried the configured number of times', async () => {
  let attempts = 0;
  const g = new TaskGraph();
  g.addTask('flaky', async () => {
    attempts++;
    if (attempts < 3) throw new Error('not yet');
    return 'ok';
  }, { retries: 3, retryDelay: 1 });

  await runQueue(g);
  assert.equal(attempts, 3);
});

test('retries stop once the task succeeds', async () => {
  let attempts = 0;
  const g = new TaskGraph();
  g.addTask('once', async () => { attempts++; return 'ok'; }, { retries: 5, retryDelay: 1 });
  await runQueue(g);
  assert.equal(attempts, 1);
});

// A hanging task holds a concurrency slot forever, which stalls the whole
// queue rather than just that task.
test('a hanging task times out instead of blocking the queue', async () => {
  const g = new TaskGraph();
  let errored = null;
  g.addTask('hang', () => new Promise(() => {}), { timeout: 30 });

  const q = new QueueManager(g, { concurrency: 1 });
  q.on('task-error', ({ error }) => { errored = error; });
  q.start();
  await new Promise((r) => setTimeout(r, 200));

  assert.ok(errored, 'expected the task to fail');
  assert.match(errored.message, /timed out/i);
});

test('higher priority tasks run first', async () => {
  const order = [];
  const g = new TaskGraph();
  g.addTask('low', async () => order.push('low'), { priority: 1 });
  g.addTask('high', async () => order.push('high'), { priority: 10 });
  g.addTask('mid', async () => order.push('mid'), { priority: 5 });
  await runQueue(g);
  assert.deepEqual(order, ['high', 'mid', 'low']);
});

test('tasks without a priority keep working', async () => {
  const order = [];
  const g = new TaskGraph();
  g.addTask('x', async () => order.push('x'));
  g.addTask('y', async () => order.push('y'));
  await runQueue(g);
  assert.equal(order.length, 2);
});

test('a task-retry event is emitted for each retry', async () => {
  const retries = [];
  const g = new TaskGraph();
  let n = 0;
  g.addTask('r', async () => { n++; if (n < 3) throw new Error('again'); }, { retries: 3, retryDelay: 1 });
  const q = new QueueManager(g, { concurrency: 1 });
  q.on('task-retry', (e) => retries.push(e.attempt));
  q.start();
  await new Promise((r) => setTimeout(r, 200));
  assert.deepEqual(retries, [1, 2]);
});

// Regression, and the worst bug this package had. getReadyTasks skipped only
// completed tasks, so a task that failed for good was handed straight back and
// re-executed in the same tick, forever, at full cpu. isComplete never became
// true either, so queue-complete never fired and the process hung.
test('a permanently failing task runs once and does not spin', async () => {
  let calls = 0;
  const g = new TaskGraph();
  g.addTask('boom', async () => { calls++; throw new Error('always fails'); });

  const q = new QueueManager(g, { concurrency: 1 });
  let completed = false;
  q.on('task-error', () => {});
  q.on('queue-complete', () => { completed = true; });
  q.start();
  await new Promise((r) => setTimeout(r, 300));

  assert.equal(calls, 1, 'a failed task must not be re-queued');
  assert.ok(completed, 'queue-complete must fire once every task has settled');
});

test('a queue with a mix of passing and failing tasks still completes', async () => {
  const g = new TaskGraph();
  g.addTask('ok', async () => 'fine');
  g.addTask('bad', async () => { throw new Error('nope'); });

  const q = new QueueManager(g, { concurrency: 2 });
  let stats = null;
  q.on('task-error', () => {});
  q.on('queue-complete', (s) => { stats = s; });
  q.start();
  await new Promise((r) => setTimeout(r, 300));

  assert.ok(stats, 'queue-complete must fire');
  assert.equal(stats.completed, 1);
  assert.equal(stats.failed, 1);
});
