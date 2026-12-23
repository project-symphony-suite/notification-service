import { fileURLToPath } from 'node:url';
import { expect, it, vi } from 'vitest';

const listener = vi.hoisted(() => ({
  listen: vi.fn(),
  close: vi.fn<(done: () => void) => void>(),
}));
vi.mock('node:http', () => ({ createServer: () => listener }));

it('binds the configured port as the executable and waits for close before exiting', async () => {
  const original = process.argv;
  const before = process.listeners('SIGTERM');
  const exit = vi.spyOn(process, 'exit').mockImplementation(() => {
    throw new Error('exited');
  });
  try {
    process.argv = [
      process.execPath,
      fileURLToPath(new URL('../src/server.ts', import.meta.url)),
    ];
    vi.stubEnv('PORT', '8123');
    await import('../src/server.js');
    expect(listener.listen).toHaveBeenCalledWith(8123, '0.0.0.0');
    const terminate = process
      .listeners('SIGTERM')
      .find((fn) => !before.includes(fn));
    if (!terminate) throw new Error('missing termination handler');
    terminate('SIGTERM');
    expect(listener.close).toHaveBeenCalledOnce();
    expect(exit).not.toHaveBeenCalled();
    const drained = listener.close.mock.calls[0]?.[0];
    if (!drained) throw new Error('missing drain callback');
    expect(drained).toThrow('exited');
    expect(exit).toHaveBeenCalledWith(0);
  } finally {
    for (const fn of process.listeners('SIGTERM'))
      if (!before.includes(fn)) process.off('SIGTERM', fn);
    process.argv = original;
    exit.mockRestore();
    vi.unstubAllEnvs();
  }
});
