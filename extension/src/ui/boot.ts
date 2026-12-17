import { mount, type Component } from 'svelte';
import { engineClient } from '../engine/connect';
import type { EngineClient } from '../engine/client';
import { setLanguage } from '../i18n';
import { browserPlatform } from '../platform/browser-platform';
import { settings } from '../settings/settings';
import type { Platform } from './context';
import './theme/index.css';

type SurfaceProps = { engine: EngineClient; platform: Platform };

/** Mount a surface (popup, side panel or sidebar, app tab) with the real engine client and browser. */
export function boot(component: Component<SurfaceProps>, surface: 'popup' | 'panel' | 'app'): void {
  // Demo states (`?demo=<id>`, the gallery at app.html?demo=gallery) load on demand.
  const demo = new URLSearchParams(location.search).get('demo');
  if (demo) {
    void import('./demo/boot').then(({ bootDemo }) => bootDemo(component, surface, demo));
    return;
  }
  setLanguage('auto');
  void settings.language.getValue().then((lang) => setLanguage(lang));
  const stopLangWatch = settings.language.watch((lang) => setLanguage(lang));
  const platform = browserPlatform();
  const engine = engineClient();
  document.body.classList.add(`surface-${surface}`);
  if (platform.capabilities.android) document.body.classList.add('touch', ...(surface === 'popup' ? ['mobile-body'] : []));
  const target = document.getElementById('root');
  if (!target) throw new Error('The page has no #root element.');
  mount(component, { target, props: { engine, platform } });
  addEventListener('pagehide', () => {
    stopLangWatch();
    engine.dispose();
  });
}
