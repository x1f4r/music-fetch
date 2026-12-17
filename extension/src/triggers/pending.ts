import { storage } from 'wxt/utils/storage';
import { isRunning, type StageState } from '../models/stage';
import type { ListenChoice } from '../settings/settings';

/**
 * The Hum shortcut opens the side panel (Chromium) or sidebar (Firefox) and asks it to
 * start humming. The panel may be opening (it takes the request on start) or already open
 * (it watches for one). Kept in `storage.session`: gone when the browser closes, and a
 * request older than a few seconds is ignored.
 */
export interface PendingStart {
  source: ListenChoice;
  at: number;
}

const MAX_AGE_MS = 15_000;
const item = storage.defineItem<PendingStart | null>('session:pendingStart', { fallback: null });

export async function requestStart(source: ListenChoice, now = Date.now()): Promise<void> {
  await item.setValue({ source, at: now });
}

/**
 * The waiting request, if fresh, removed so only one surface acts on it. Every open surface
 * hears of a request at the same moment, so reading and removing it happens under a lock.
 */
export function takePendingStart(now = Date.now()): Promise<PendingStart | null> {
  const take = async () => {
    const pending = await item.getValue();
    if (!pending) return null;
    await item.removeValue();
    return now - pending.at <= MAX_AGE_MS ? pending : null;
  };
  const locks = (navigator as { locks?: LockManager }).locks;
  return locks ? locks.request('mf-pending-start', take) : take();
}

/**
 * Act on the request once the surface is `ready` if there is one, and on every later one
 * until the returned function is called (also before `ready`). A hidden app tab leaves it to
 * the panel the shortcut opens: it would hum unseen, and Firefox gives it no microphone.
 */
export function followPendingStart(start: (source: ListenChoice) => void, ready: Promise<unknown> = Promise.resolve()): () => void {
  let stops: (() => void)[] | null = [];
  const take = () => {
    if (document.visibilityState === 'hidden') return;
    void takePendingStart()
      .then((pending) => pending && start(pending.source))
      .catch(() => undefined);
  };
  void ready.then(() => {
    if (!stops) return;
    take();
    document.addEventListener('visibilitychange', take);
    stops.push(
      () => document.removeEventListener('visibilitychange', take),
      item.watch((value) => {
        if (value) take();
      }),
    );
  });
  return () => {
    stops?.forEach((stop) => stop());
    stops = null;
  };
}

/** Demo states (`?demo=`) never act on a real request. */
export function isDemo(): boolean {
  return typeof location !== 'undefined' && new URLSearchParams(location.search).has('demo');
}

/**
 * What the shortcut does on a surface that already shows the stage: start with `source`,
 * or, pressed again while listening, stop and identify (like the Listen button).
 */
export function startFromShortcut(listen: { stage: StageState; toggle(): Promise<void>; listenWith(source: ListenChoice): Promise<void> }, source: ListenChoice): void {
  void (isRunning(listen.stage) ? listen.toggle() : listen.listenWith(source));
}
