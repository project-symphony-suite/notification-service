import { afterEach, expect, it, vi } from 'vitest';
const lifecycle = vi.hoisted(() => ({
  stop: vi.fn<() => Promise<void>>().mockResolvedValue(undefined),
  end: vi.fn<() => Promise<void>>().mockResolvedValue(undefined),
  start: vi.fn<() => Promise<() => Promise<void>>>(),
}));
vi.mock('../src/messaging.js', () => ({
  settings: { database: 'test' },
  start: lifecycle.start,
}));
vi.mock('pg', () => ({
  Pool: class {
    on = vi.fn();
    end = lifecycle.end;
  },
}));
afterEach(() => {
  vi.restoreAllMocks();
  vi.resetModules();
  vi.clearAllMocks();
});
it('drains the worker before closing postgres on termination', async () => {
  lifecycle.start.mockResolvedValueOnce(lifecycle.stop);
  const signals = vi.spyOn(process, 'once');
  const previous = process.listeners('SIGINT');
  const before = process.listeners('SIGTERM');
  const worker = import('../src/worker.js');
  try {
    await vi.waitFor(() => {
      expect(signals).toHaveBeenCalledWith('SIGTERM', expect.any(Function));
    });
    const handler = process
      .listeners('SIGTERM')
      .find((fn) => !before.includes(fn));
    if (!handler) throw new Error('missing shutdown listener');
    handler('SIGTERM');
    await worker;
    expect(lifecycle.stop).toHaveBeenCalledOnce();
    expect(lifecycle.end).toHaveBeenCalledOnce();
    expect(lifecycle.stop).toHaveBeenCalledBefore(lifecycle.end);
  } finally {
    for (const fn of process.listeners('SIGTERM'))
      if (!before.includes(fn)) process.off('SIGTERM', fn);
    for (const fn of process.listeners('SIGINT'))
      if (!previous.includes(fn)) process.off('SIGINT', fn);
  }
});
it('exits nonzero and redacts startup failures', async () => {
  lifecycle.start.mockRejectedValueOnce(
    new Error('sensitive connection string'),
  );
  const error = vi.spyOn(console, 'error').mockImplementation(() => undefined);
  const exit = vi.spyOn(process, 'exit').mockImplementation(() => {
    throw new Error('worker exited');
  });
  await expect(import('../src/worker.js')).rejects.toThrow('worker exited');
  expect(exit).toHaveBeenCalledWith(1);
  expect(error).toHaveBeenCalledWith(
    'Notification worker unavailable. Check database and broker health.',
  );
});
